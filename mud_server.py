#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронный MUD-сервер с пошаговым PvP и транзакционным сохранением.

Этот файл является монолитным демонстрационным прототипом для дипломного
проекта. Архитектура специально построена вокруг одного сетевого потока:
модуль ``selectors`` наблюдает за неблокирующими TCP-сокетами, принимает
новые подключения, читает команды и отправляет накопленный вывод игрокам.

Проблема такого подхода возникает при сохранении состояния: надежная запись
на диск требует ``flush()`` и ``os.fsync()``, а эти системные вызовы могут
заблокировать поток на миллисекунды или секунды. Если вызвать их прямо из
сетевого цикла, все игроки заметят микрофризы. Поэтому сервер делает снимок
состояния игрока в основном потоке, а саму транзакционную запись передает в
``ThreadPoolExecutor``. Сетевой цикл продолжает обслуживать клиентов, пока
фоновые рабочие потоки записывают JSON во временный файл, синхронизируют его
с диском и атомарно заменяют старое сохранение через ``os.replace()``.

Запуск:
    python mud_server.py --host 127.0.0.1 --port 4000

Проверка встроенных тестов:
    python mud_server.py --self-test
"""

from __future__ import annotations

import argparse
import copy
import errno
import json
import os
import random
import re
import selectors
import signal
import socket
import sys
import tempfile
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, Iterable, List, Optional, Tuple


MAX_HP = 100
BASE_ATTACK = 15
TURN_SECONDS = 15.0
USERNAME_RE = re.compile(r"^[A-Za-zА-Яа-яЁё0-9_-]{2,20}$")


class Color:
    """ANSI escape-последовательности для терминального интерфейса."""

    RESET = "\033[0m"
    BOLD = "\033[1m"
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    BLUE = "\033[34m"
    MAGENTA = "\033[35m"
    CYAN = "\033[36m"
    DIM = "\033[2m"
    CLEAR = "\033[2J\033[H"


class PlayerState(str, Enum):
    """Состояния конечного автомата игрока."""

    EXPLORING = "EXPLORING"
    COMBAT = "COMBAT"


@dataclass
class Player:
    """Игровая сущность пользователя.

    Args:
        username: Уникальное имя игрока.
        hp: Текущее здоровье, ограничено диапазоном 0..100.
        attack_power: Базовая сила атаки.
        gold: Количество золота.
        current_room: Идентификатор текущей комнаты.
        inventory: Список предметов в инвентаре.
        state: Состояние FSM: исследование мира или бой.

    Returns:
        Экземпляр ``Player`` хранит только сериализуемое состояние игрока.

    Raises:
        ValueError: Может быть выброшено вызывающим кодом при некорректном
            имени игрока до создания объекта.
    """

    username: str
    hp: int = MAX_HP
    attack_power: int = BASE_ATTACK
    gold: int = 25
    current_room: str = "square"
    inventory: List[str] = field(default_factory=lambda: ["зелье"])
    state: PlayerState = PlayerState.EXPLORING

    def to_dict(self) -> Dict[str, object]:
        """Преобразует игрока в JSON-совместимый словарь.

        Returns:
            dict: Глубоко копируемое состояние игрока.
        """

        return {
            "username": self.username,
            "hp": self.hp,
            "attack_power": self.attack_power,
            "gold": self.gold,
            "current_room": self.current_room,
            "inventory": list(self.inventory),
            "state": PlayerState.EXPLORING.value,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, object]) -> "Player":
        """Восстанавливает игрока из словаря сохранения.

        Args:
            data: Данные, прочитанные из JSON-файла.

        Returns:
            Player: Восстановленный игрок.

        Raises:
            KeyError: Если в сохранении отсутствует ``username``.
            TypeError: Если сохранение содержит несовместимые типы.
        """

        player = cls(username=str(data["username"]))
        player.hp = int(data.get("hp", MAX_HP))
        player.attack_power = int(data.get("attack_power", BASE_ATTACK))
        player.gold = int(data.get("gold", 25))
        player.current_room = str(data.get("current_room", "square"))
        inventory = data.get("inventory", ["зелье"])
        player.inventory = list(inventory) if isinstance(inventory, list) else ["зелье"]
        player.state = PlayerState.EXPLORING
        player.hp = max(1, min(MAX_HP, player.hp))
        return player


@dataclass
class Room:
    """Описание комнаты игрового мира.

    Args:
        room_id: Стабильный идентификатор комнаты.
        title: Отображаемое название.
        description: Текстовое описание.
        exits: Карта направлений в соседние комнаты.
    """

    room_id: str
    title: str
    description: str
    exits: Dict[str, str]


@dataclass
class ClientSession:
    """Сетевое состояние подключенного клиента.

    Args:
        sock: Неблокирующий TCP-сокет клиента.
        address: Адрес клиента.
        input_buffer: Накопленные байты до символа новой строки.
        output_buffer: Очередь байтов для неблокирующей отправки.
        player: Авторизованный игрок или ``None`` до ввода имени.
    """

    sock: socket.socket
    address: Tuple[str, int]
    input_buffer: bytes = b""
    output_buffer: bytes = b""
    player: Optional[Player] = None


class TransactionalSaveManager:
    """Менеджер фонового транзакционного сохранения игроков.

    Args:
        save_dir: Каталог для JSON-сохранений.
        max_workers: Число фоновых потоков записи.

    Raises:
        OSError: При невозможности создать каталог сохранений.
    """

    def __init__(self, save_dir: str = "saves", max_workers: int = 2) -> None:
        self.save_dir = Path(save_dir)
        self.save_dir.mkdir(parents=True, exist_ok=True)
        self.executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="save")
        self.pending: List[Future] = []

    def load_player(self, username: str) -> Optional[Player]:
        """Загружает игрока из JSON-файла, если сохранение существует.

        Args:
            username: Имя игрока.

        Returns:
            Player | None: Восстановленный игрок или ``None``.
        """

        path = self._player_path(username)
        if not path.exists():
            return None
        with path.open("r", encoding="utf-8") as file:
            return Player.from_dict(json.load(file))

    def request_save(self, player: Player) -> None:
        """Создает snapshot игрока и отправляет запись в пул потоков.

        Args:
            player: Игрок, состояние которого нужно сохранить.
        """

        snapshot = copy.deepcopy(player.to_dict())
        future = self.executor.submit(self._write_snapshot, snapshot)
        self.pending.append(future)

    def poll(self) -> None:
        """Собирает завершенные фоновые задачи и логирует результат."""

        active: List[Future] = []
        for future in self.pending:
            if not future.done():
                active.append(future)
                continue
            try:
                username, path, thread_id = future.result()
                print(f"[save ok] player={username} path={path} thread={thread_id}")
            except Exception as exc:  # noqa: BLE001 - сервер должен пережить сбой диска.
                print(f"[save fail] {exc!r}", file=sys.stderr)
        self.pending = active

    def shutdown(self) -> None:
        """Завершает пул потоков после обработки очереди сохранений."""

        self.executor.shutdown(wait=True)
        self.poll()

    def _player_path(self, username: str) -> Path:
        """Возвращает путь сохранения для игрока.

        Args:
            username: Имя игрока.

        Returns:
            Path: Путь ``saves/<username>.json``.
        """

        safe_name = re.sub(r"[^A-Za-zА-Яа-яЁё0-9_-]", "_", username)
        return self.save_dir / f"{safe_name}.json"

    def _write_snapshot(self, snapshot: Dict[str, object]) -> Tuple[str, str, int]:
        """Выполняет атомарную запись snapshot во временном потоке.

        Args:
            snapshot: Глубокая копия состояния игрока.

        Returns:
            tuple[str, str, int]: Имя игрока, путь сохранения и ID потока.

        Raises:
            OSError: При ошибке записи, синхронизации или замены файла.
        """

        username = str(snapshot["username"])
        final_path = self._player_path(username)
        temp_path: Optional[Path] = None
        try:
            # NamedTemporaryFile создается в том же каталоге, чтобы os.replace()
            # оставался атомарным в пределах одного файлового тома.
            with tempfile.NamedTemporaryFile(
                "w",
                encoding="utf-8",
                dir=self.save_dir,
                prefix=f".{username}.",
                suffix=".tmp",
                delete=False,
            ) as file:
                temp_path = Path(file.name)
                json.dump(snapshot, file, ensure_ascii=False, indent=2, sort_keys=True)
                file.write("\n")
                # flush передает данные из буфера Python в ОС.
                file.flush()
                # fsync просит ОС физически зафиксировать содержимое файла.
                os.fsync(file.fileno())
            # os.replace атомарно подменяет старое сохранение новым.
            os.replace(temp_path, final_path)
            self._fsync_directory_best_effort()
            return username, str(final_path), threading.get_ident()
        except Exception:
            if temp_path and temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass
            raise

    def _fsync_directory_best_effort(self) -> None:
        """Пытается синхронизировать запись каталога после ``os.replace``.

        На POSIX это усиливает гарантию durability для самой операции
        переименования. На Windows открытие каталога через ``os.open`` обычно
        недоступно, поэтому ошибка безопасно игнорируется.
        """

        if os.name == "nt":
            return
        try:
            dir_fd = os.open(self.save_dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            return


class BattleSession:
    """Пошаговая PvP-сессия между двумя игроками.

    Args:
        server: Сервер, через который отправляются сообщения игрокам.
        first: Игрок, начинающий бой.
        second: Второй участник боя.
    """

    def __init__(self, server: "MUDServer", first: Player, second: Player) -> None:
        self.server = server
        self.players = [first, second]
        self.turn_index = 0
        self.deadline = time.monotonic() + TURN_SECONDS
        for player in self.players:
            player.state = PlayerState.COMBAT

    def current(self) -> Player:
        """Возвращает игрока, чей ход активен.

        Returns:
            Player: Текущий активный игрок.
        """

        return self.players[self.turn_index]

    def opponent(self) -> Player:
        """Возвращает противника активного игрока.

        Returns:
            Player: Оппонент текущего игрока.
        """

        return self.players[1 - self.turn_index]

    def contains(self, player: Player) -> bool:
        """Проверяет, участвует ли игрок в сессии.

        Args:
            player: Проверяемый игрок.

        Returns:
            bool: ``True``, если игрок находится в этой битве.
        """

        return player in self.players

    def start(self) -> None:
        """Отправляет стартовый экран боя обоим участникам."""

        names = f"{self.players[0].username} vs {self.players[1].username}"
        self._render_all(f"Бой начался: {names}! Ходит {self.current().username}.")

    def handle_command(self, player: Player, command: str) -> None:
        """Обрабатывает боевую команду игрока.

        Args:
            player: Игрок, отправивший команду.
            command: Нормализованная команда без завершающего перевода строки.
        """

        if player != self.current():
            self.server.send_player(player, self.server.render_ascii_screen(player, "Сейчас не ваш ход."))
            return
        if command in {"удар", "hit", "attack"}:
            self._strike(player, self.opponent(), automatic=False)
        elif command in {"лечиться", "лечить", "heal"}:
            self._heal(player)
        elif command in {"сдаться", "yield", "surrender"}:
            self._finish(winner=self.opponent(), loser=player, reason=f"{player.username} сдался.")
        elif command in {"статус", "status"}:
            self.server.send_player(player, self.server.render_ascii_screen(player, "Статус обновлен."))
        else:
            self.server.send_player(player, self.server.render_ascii_screen(player, "Команды боя: удар, лечиться, сдаться."))

    def tick(self) -> bool:
        """Проверяет таймер хода и выполняет автоудар при просрочке.

        Returns:
            bool: ``True``, если бой завершен и его можно удалить.
        """

        if time.monotonic() < self.deadline:
            return False
        attacker = self.opponent()
        skipped = self.current()
        self._strike(
            attacker,
            skipped,
            automatic=True,
            prefix=f"{skipped.username} пропустил ход. ",
        )
        return self.is_finished()

    def is_finished(self) -> bool:
        """Проверяет, есть ли среди участников побежденный игрок.

        Returns:
            bool: ``True``, если хотя бы один игрок имеет HP <= 0.
        """

        return any(player.hp <= 0 for player in self.players)

    def force_disconnect(self, player: Player) -> None:
        """Завершает бой при отключении одного из участников.

        Args:
            player: Отключившийся игрок.
        """

        if player not in self.players:
            return
        other = self.players[0] if self.players[1] == player else self.players[1]
        self._finish(winner=other, loser=player, reason=f"{player.username} покинул игру.")

    def _strike(self, attacker: Player, defender: Player, automatic: bool, prefix: str = "") -> None:
        """Наносит урон и переводит ход.

        Args:
            attacker: Атакующий игрок.
            defender: Защищающийся игрок.
            automatic: Признак удара по таймеру.
        """

        variance = 0 if automatic else random.randint(-3, 5)
        damage = max(1, attacker.attack_power + variance)
        defender.hp = max(0, defender.hp - damage)
        message = (
            f"{prefix}{attacker.username} наносит {damage} урона игроку "
            f"{defender.username}. HP цели: {defender.hp}/{MAX_HP}."
        )
        if defender.hp <= 0:
            self._finish(winner=attacker, loser=defender, reason=f"{defender.username} побежден.")
            return
        self._next_turn(message)

    def _heal(self, player: Player) -> None:
        """Использует зелье лечения из инвентаря.

        Args:
            player: Игрок, который лечится.
        """

        if "зелье" not in player.inventory:
            self.server.send_player(player, self.server.render_ascii_screen(player, "В инвентаре нет зелья."))
            return
        player.inventory.remove("зелье")
        healed = min(30, MAX_HP - player.hp)
        player.hp += healed
        self._next_turn(f"{player.username} лечится на {healed} HP.")

    def _next_turn(self, message: str) -> None:
        """Передает ход следующему игроку и обновляет дедлайн."""

        self.turn_index = 1 - self.turn_index
        self.deadline = time.monotonic() + TURN_SECONDS
        active = self.current()
        self._render_all(f"{message} Следующий ход: {active.username}.")

    def _announce_turn(self) -> None:
        """Сообщает участникам, чей ход сейчас активен."""

        active = self.current()
        for player in self.players:
            marker = "Ваш ход." if player == active else f"Ход игрока {active.username}."
            self.server.send_player(player, self.server.render_ascii_screen(player, f"{marker} Таймер: {int(TURN_SECONDS)} сек."))

    def _render_all(self, message: str) -> None:
        """Отправляет один синхронный боевой экран обоим участникам.

        Args:
            message: Сообщение журнала, одинаковое для обоих игроков.
        """

        for player in self.players:
            self.server.send_player(player, self.server.render_ascii_screen(player, message))

    def _finish(self, winner: Player, loser: Player, reason: str) -> None:
        """Фиксирует результат боя, награды и сохранения.

        Args:
            winner: Победитель.
            loser: Проигравший.
            reason: Текстовая причина завершения.
        """

        reward = max(5, min(50, loser.gold // 2 + 10))
        penalty = min(loser.gold, max(5, loser.gold // 2))
        winner.gold += reward
        loser.gold -= penalty
        winner.hp = max(1, min(MAX_HP, winner.hp + 10))
        loser.hp = 50
        loser.current_room = "tavern"
        for player in self.players:
            player.state = PlayerState.EXPLORING
        self.server.finish_battle(
            self,
            f"{winner.username} победил и получил {reward} золота. {loser.username} возрожден в таверне.",
        )


class MUDServer:
    """Неблокирующий TCP MUD-сервер.

    Args:
        host: IP-адрес для прослушивания.
        port: TCP-порт для прослушивания.
        save_dir: Каталог сохранений.
        encoding: Кодировка сетевого протокола для текста.

    Raises:
        OSError: При ошибке создания серверного сокета.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 4000,
        save_dir: str = "saves",
        encoding: str = "utf-8",
    ) -> None:
        self.host = host
        self.port = port
        self.encoding = encoding
        self.selector = selectors.DefaultSelector()
        self.save_manager = TransactionalSaveManager(save_dir=save_dir)
        self.clients: Dict[socket.socket, ClientSession] = {}
        self.players: Dict[str, Player] = {}
        self.battles: List[BattleSession] = []
        self.running = False
        self.server_sock: Optional[socket.socket] = None
        self.rooms = self._build_world()

    def start(self) -> None:
        """Запускает сервер и входит в основной цикл событий."""

        self.running = True
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.setblocking(False)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen()
        self.selector.register(self.server_sock, selectors.EVENT_READ, self._accept)
        print(f"MUD-сервер слушает {self.host}:{self.port}")
        try:
            while self.running:
                self._run_once()
        finally:
            self.close()

    def stop(self) -> None:
        """Запрашивает остановку основного цикла сервера."""

        self.running = False

    def close(self) -> None:
        """Закрывает сокеты, селектор и пул сохранения."""

        for session in list(self.clients.values()):
            self._disconnect(session, announce=False)
        if self.server_sock is not None:
            try:
                self.selector.unregister(self.server_sock)
            except Exception:
                pass
            self.server_sock.close()
        self.save_manager.shutdown()
        self.selector.close()

    def send_player(self, player: Player, text: str) -> None:
        """Ставит текст в очередь отправки игроку.

        Args:
            player: Получатель.
            text: Текст в UTF-8.
        """

        session = self._session_by_player(player)
        if session is not None:
            self._queue(session, text)

    def broadcast_players(self, players: Iterable[Player], text: str) -> None:
        """Отправляет сообщение нескольким игрокам.

        Args:
            players: Получатели.
            text: Текст сообщения.
        """

        for player in players:
            self.send_player(player, text)

    def finish_battle(self, battle: BattleSession, message: str = "Бой завершен.") -> None:
        """Удаляет бой из активных и запускает сохранение участников.

        Args:
            battle: Завершенная PvP-сессия.
            message: Итоговое сообщение для обоих игроков.
        """

        if battle in self.battles:
            self.battles.remove(battle)
        for player in battle.players:
            self.save_manager.request_save(player)
            self.send_player(player, self.render_ascii_screen(player, message))

    def render_status(self, player: Player) -> str:
        """Формирует ANSI-статус игрока с полосой здоровья.

        Args:
            player: Игрок, чей статус нужен.

        Returns:
            str: Готовый текст статуса.
        """

        filled = max(0, min(10, round(player.hp / MAX_HP * 10)))
        empty = 10 - filled
        bar_color = Color.GREEN if player.hp >= 60 else Color.YELLOW if player.hp >= 30 else Color.RED
        bar = f"{bar_color}{'#' * filled}{Color.DIM}{'.' * empty}{Color.RESET}"
        inventory = ", ".join(player.inventory) if player.inventory else "пусто"
        return (
            f"{Color.BOLD}{player.username}{Color.RESET}\n"
            f"HP: [{bar}] {player.hp}/{MAX_HP}\n"
            f"Атака: {player.attack_power} | Золото: {player.gold} | Комната: "
            f"{self.rooms[player.current_room].title}\n"
            f"Инвентарь: {inventory}\n"
        )

    def describe_room(self, player: Player) -> str:
        """Возвращает описание текущей комнаты игрока.

        Args:
            player: Игрок.

        Returns:
            str: Текст комнаты, выходов и соседних игроков.
        """

        room = self.rooms[player.current_room]
        others = [
            other.username
            for other in self.players.values()
            if other.username != player.username and other.current_room == player.current_room
        ]
        people = ", ".join(others) if others else "никого"
        exits = ", ".join(room.exits.keys()) if room.exits else "нет"
        return (
            f"\n{Color.BOLD}{Color.BLUE}{room.title}{Color.RESET}\n"
            f"{room.description}\n"
            f"Выходы: {exits}. Здесь: {people}.\n"
        )

    def render_ascii_screen(self, player: Player, message: str = "") -> str:
        """Рисует полноэкранный ASCII-интерфейс в стиле roguelike.

        Args:
            player: Игрок, для которого строится экран.
            message: Короткое сообщение для нижней панели.

        Returns:
            str: ANSI-экран с ASCII-картой, HUD и журналом.
        """

        room = self.rooms[player.current_room]
        battle = self._battle_by_player(player)
        enemy_line = " Враг : -"
        turn = "-"
        if battle is not None:
            enemy_player = battle.players[1] if battle.players[0] == player else battle.players[0]
            enemy_line = f" Враг : {enemy_player.username:<20} HP {enemy_player.hp}/{MAX_HP}"
            turn = "ВЫ" if battle.current() == player else battle.current().username

        hp_bar = self._ascii_bar(player.hp, MAX_HP, 24)
        players_here = [
            other.username
            for other in self.players.values()
            if other.username != player.username and other.current_room == player.current_room
        ]
        people = ", ".join(players_here) if players_here else "никого"
        exits = ", ".join(self._exit_aliases(room.exits.keys())) or "нет"
        inventory = ", ".join(player.inventory) if player.inventory else "пусто"
        command_line = "Ввод: север юг восток запад | атаковать <имя> | статус | кто | карта | выход"
        hotkey_lines = [
            "Клавиши: WASD/стрелки - ходить | T - выбрать цель",
            "Бой: H/F - удар | E - лечение | Y - сдаться",
            "Сервис: X - статус | O - кто онлайн | M - карта | Q - выход | : - команда",
        ]
        if player.state == PlayerState.COMBAT:
            command_line = "Ввод в бою: удар | лечиться | сдаться | статус"
            hotkey_lines = [
                "Клавиши боя: H/F - удар | E - лечиться | Y - сдаться",
                "Сервис: X - статус | M - обновить экран | Q - выход | : - команда",
            ]

        lines = [
            Color.CLEAR,
            f"{Color.CYAN}+------------------------------------------------------------------------------+{Color.RESET}",
            f"{Color.CYAN}|{Color.RESET} {self._fit('VIKING MUD RPG :: РУССКИЙ ASCII-ТЕРМИНАЛ', 76)} {Color.CYAN}|{Color.RESET}",
            f"{Color.CYAN}+-------------------------------+----------------------------------------------+{Color.RESET}",
        ]
        map_lines = self._render_world_map(player)
        hud_lines = [
            f" Имя  : {player.username:<35}",
            f" HP   : [{hp_bar}] {player.hp:>3}/{MAX_HP:<3}",
            f" Атака: {player.attack_power:<4} Золото: {player.gold:<7}",
            f" Режим: {self._state_label(player.state):<35}",
            f" Место: {room.title:<35}",
            f" Выход: {exits:<35}",
            f" Рядом: {people:<35}",
            f" Сумка: {inventory:<35}",
            enemy_line,
            f" Ход  : {turn:<35}",
        ]
        for left, right in zip(map_lines, hud_lines):
            lines.append(
                f"{Color.CYAN}|{Color.RESET}{self._fit(left, 31)}"
                f"{Color.CYAN}|{Color.RESET}{self._fit(right, 46)}{Color.CYAN}|{Color.RESET}"
            )
        lines.append(f"{Color.CYAN}+-------------------------------+----------------------------------------------+{Color.RESET}")
        for wrapped in self._wrap_lines(room.description, 76, max_lines=2):
            lines.append(f"{Color.CYAN}|{Color.RESET} {self._fit(wrapped, 76)} {Color.CYAN}|{Color.RESET}")
        lines.append(f"{Color.CYAN}|{Color.RESET} {self._fit(command_line, 76)} {Color.CYAN}|{Color.RESET}")
        for hotkey_line in hotkey_lines:
            lines.append(f"{Color.CYAN}|{Color.RESET} {self._fit(hotkey_line, 76)} {Color.CYAN}|{Color.RESET}")
        for wrapped in self._wrap_lines("Журнал: " + (message or "готово"), 76, max_lines=2):
            lines.append(f"{Color.CYAN}|{Color.RESET} {self._fit(wrapped, 76)} {Color.CYAN}|{Color.RESET}")
        lines.extend(
            [
                f"{Color.CYAN}+------------------------------------------------------------------------------+{Color.RESET}",
                "> ",
            ]
        )
        return "\n".join(lines)

    def _render_world_map(self, player: Player) -> List[str]:
        """Возвращает левую панель ASCII-карты фиксированной ширины.

        Args:
            player: Игрок, отмеченный символом ``@``.

        Returns:
            list[str]: Десять строк шириной 31 символ.
        """

        marks = {"square": " ", "arena": " ", "tavern": " "}
        marks[player.current_room] = "@"
        for other in self.players.values():
            if other.username != player.username and other.current_room in marks:
                marks[other.current_room] = "*" if marks[other.current_room] == " " else "@"
        return [
            "                               ",
            "          +---------+          ",
            f"          | АРЕНА {marks['arena']} |          ",
            "          +----+----+          ",
            "               |               ",
            " +---------+   |   +---------+ ",
            f" | ГОРОД  {marks['square']}|---+---| ТАВЕРН {marks['tavern']}| ",
            " +---------+       +---------+ ",
            "                               ",
            " Легенда: @ вы, * игрок        ",
        ]

    @staticmethod
    def _ascii_bar(value: int, maximum: int, width: int) -> str:
        """Строит ASCII-полоску значения.

        Args:
            value: Текущее значение.
            maximum: Максимум.
            width: Ширина шкалы.

        Returns:
            str: Строка вида ``########....``.
        """

        filled = max(0, min(width, round(value / maximum * width)))
        return "#" * filled + "." * (width - filled)

    @staticmethod
    def _fit(text: str, width: int) -> str:
        """Обрезает или дополняет строку до фиксированной ширины.

        Args:
            text: Исходный текст.
            width: Требуемая ширина.

        Returns:
            str: Строка ровно ``width`` символов.
        """

        clean = text.replace("\r", " ").replace("\n", " ").replace("\t", " ")
        if len(clean) > width:
            clean = clean[: max(0, width - 3)] + "..."
        return clean.ljust(width)

    @staticmethod
    def _wrap_lines(text: str, width: int, max_lines: int) -> List[str]:
        """Разбивает текст на несколько строк без потери важных слов.

        Args:
            text: Исходный текст.
            width: Максимальная ширина строки.
            max_lines: Максимальное число строк.

        Returns:
            list[str]: Строки для вывода в нижней панели.
        """

        words = text.replace("\r", " ").replace("\n", " ").replace("\t", " ").split()
        lines: List[str] = []
        current = ""
        for word in words:
            candidate = word if not current else f"{current} {word}"
            if len(candidate) <= width:
                current = candidate
                continue
            if current:
                lines.append(current)
            current = word
            if len(lines) == max_lines:
                break
        if current and len(lines) < max_lines:
            lines.append(current)
        if not lines:
            lines.append("")
        if len(lines) == max_lines and words:
            original = " ".join(words)
            rendered = " ".join(lines)
            if len(rendered) < len(original) and len(lines[-1]) >= 3:
                lines[-1] = lines[-1][: max(0, width - 3)] + "..."
        return lines

    @staticmethod
    def _exit_aliases(exits: Iterable[str]) -> List[str]:
        """Переводит русские направления в короткие ASCII-подсказки.

        Args:
            exits: Имена выходов комнаты.

        Returns:
            list[str]: Список направлений для HUD.
        """

        aliases = {
            "север": "север",
            "юг": "юг",
            "восток": "восток",
            "запад": "запад",
        }
        return [aliases.get(exit_name, exit_name) for exit_name in exits]

    @staticmethod
    def _state_label(state: PlayerState) -> str:
        """Возвращает русское имя состояния игрока.

        Args:
            state: Состояние FSM.

        Returns:
            str: Человекочитаемая подпись.
        """

        return "ИССЛЕДОВАНИЕ" if state == PlayerState.EXPLORING else "БОЙ"

    def _run_once(self) -> None:
        """Один оборот цикла selector: сеть, таймеры, фоновые сохранения."""

        for key, mask in self.selector.select(timeout=0.5):
            callback = key.data
            callback(key.fileobj, mask)
        self._tick_battles()
        self.save_manager.poll()

    def _accept(self, sock: socket.socket, _mask: int) -> None:
        """Принимает новое TCP-подключение.

        Args:
            sock: Серверный сокет.
            _mask: Маска событий selector.
        """

        client, address = sock.accept()
        client.setblocking(False)
        session = ClientSession(sock=client, address=address)
        self.clients[client] = session
        self.selector.register(client, selectors.EVENT_READ, self._service_client)
        self._queue(
            session,
            f"{Color.CYAN}Добро пожаловать в Viking MUD RPG.{Color.RESET}\n"
            "Введите имя игрока (2-20 символов, буквы/цифры/_/-): ",
        )
        print(f"[connect] {address}")

    def _service_client(self, sock: socket.socket, mask: int) -> None:
        """Обслуживает чтение и запись клиентского сокета.

        Args:
            sock: Клиентский сокет.
            mask: Маска готовности ``selectors``.
        """

        session = self.clients.get(sock)
        if session is None:
            return
        if mask & selectors.EVENT_READ:
            if not self._read_from_client(session):
                return
        if mask & selectors.EVENT_WRITE:
            self._write_to_client(session)

    def _read_from_client(self, session: ClientSession) -> bool:
        """Читает доступные байты и выделяет команды по ``\\n``.

        Args:
            session: Клиентская сессия.

        Returns:
            bool: ``False``, если клиент отключен.
        """

        try:
            chunk = session.sock.recv(4096)
        except BlockingIOError:
            return True
        except ConnectionError:
            self._disconnect(session)
            return False
        if not chunk:
            self._disconnect(session)
            return False
        session.input_buffer += chunk
        while b"\n" in session.input_buffer:
            line, session.input_buffer = session.input_buffer.split(b"\n", 1)
            command = line.decode(self.encoding, errors="replace").strip()
            self._handle_line(session, command)
        if len(session.input_buffer) > 8192:
            self._queue(session, "Слишком длинная команда. Буфер очищен.\n")
            session.input_buffer = b""
        return True

    def _write_to_client(self, session: ClientSession) -> None:
        """Отправляет накопленный output buffer без блокировки.

        Args:
            session: Клиентская сессия.
        """

        if not session.output_buffer:
            self._update_interest(session)
            return
        try:
            sent = session.sock.send(session.output_buffer)
            session.output_buffer = session.output_buffer[sent:]
        except (BlockingIOError, InterruptedError):
            return
        except ConnectionError:
            self._disconnect(session)
            return
        self._update_interest(session)

    def _handle_line(self, session: ClientSession, command: str) -> None:
        """Маршрутизирует строку как логин, команду мира или команду боя.

        Args:
            session: Клиентская сессия.
            command: Строка команды.
        """

        if not command:
            return
        if session.player is None:
            self._login(session, command)
            return
        player = session.player
        if player.state == PlayerState.COMBAT:
            battle = self._battle_by_player(player)
            if battle is None:
                player.state = PlayerState.EXPLORING
            else:
                try:
                    battle.handle_command(player, command.lower())
                except Exception as exc:  # noqa: BLE001 - ошибка команды не должна ронять сессию.
                    self.send_player(player, self.render_ascii_screen(player, f"Ошибка команды боя: {exc!r}"))
                return
        try:
            self._handle_exploring(player, command)
        except Exception as exc:  # noqa: BLE001 - защищаем сетевой цикл от падения на вводе.
            self.send_player(player, self.render_ascii_screen(player, f"Ошибка команды: {exc!r}"))

    def _login(self, session: ClientSession, username: str) -> None:
        """Авторизует клиента по имени игрока.

        Args:
            session: Клиентская сессия.
            username: Запрошенное имя игрока.
        """

        username = username.strip()
        if not USERNAME_RE.match(username):
            self._queue(session, "Некорректное имя. Попробуйте снова: ")
            return
        if username in self.players:
            self._queue(session, "Такой игрок уже в сети. Введите другое имя: ")
            return
        try:
            player = self.save_manager.load_player(username) or Player(username=username)
        except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            self._queue(session, f"Сохранение повреждено или недоступно: {exc}. Создан новый персонаж.\n")
            player = Player(username=username)
        session.player = player
        self.players[player.username] = player
        self._queue(session, self.render_ascii_screen(player, f"Вы вошли как {player.username}."))

    def _handle_exploring(self, player: Player, command: str) -> None:
        """Обрабатывает команды режима исследования.

        Args:
            player: Игрок.
            command: Команда пользователя.
        """

        raw = command.strip()
        lower = raw.lower()
        if lower in {"помощь", "help", "?"}:
            self.send_player(player, self.render_ascii_screen(player, "Команды показаны в нижней панели."))
        elif lower in {"осмотреться", "look", "l", "map", "карта", "ui", "интерфейс", "redraw"}:
            self.send_player(player, self.render_ascii_screen(player, "Экран обновлен."))
        elif lower in {"статус", "status"}:
            self.send_player(player, self.render_ascii_screen(player, "Статус обновлен."))
        elif lower in {"кто", "who"}:
            names = ", ".join(sorted(self.players)) or "никого"
            self.send_player(player, self.render_ascii_screen(player, f"Онлайн: {names}"))
        elif lower in {"выход", "quit", "exit"}:
            session = self._session_by_player(player)
            if session:
                self._queue(session, "До встречи. Состояние сохранено.\n")
                self.save_manager.request_save(player)
                self._disconnect(session, announce=False)
        elif lower in {"север", "юг", "восток", "запад", "north", "south", "east", "west"}:
            self._move(player, self._normalize_direction(lower))
        elif lower.startswith("атаковать ") or lower.startswith("attack "):
            target = raw.split(maxsplit=1)[1].strip()
            self._start_battle(player, target)
        elif lower in {"атаковать", "attack"}:
            self.send_player(player, self.render_ascii_screen(player, "Укажите цель: атаковать <имя> или нажмите T в клиенте."))
        else:
            self.send_player(player, self.render_ascii_screen(player, "Неизвестная команда. Нажмите ? или введите помощь."))

    def _move(self, player: Player, direction: str) -> None:
        """Перемещает игрока между комнатами.

        Args:
            player: Игрок.
            direction: Нормализованное русское направление.
        """

        room = self.rooms[player.current_room]
        next_room = room.exits.get(direction)
        if next_room is None:
            self.send_player(player, self.render_ascii_screen(player, "Прохода в эту сторону нет."))
            return
        player.current_room = next_room
        self.save_manager.request_save(player)
        self.send_player(player, self.render_ascii_screen(player, "Вы перешли в другую область."))

    def _start_battle(self, attacker: Player, target_name: str) -> None:
        """Создает PvP-сессию на арене.

        Args:
            attacker: Инициатор боя.
            target_name: Имя цели.
        """

        if attacker.current_room != "arena":
            self.send_player(attacker, self.render_ascii_screen(attacker, "PvP доступен только на Арене."))
            return
        defender = self._player_by_name(target_name)
        if defender is None:
            self.send_player(attacker, self.render_ascii_screen(attacker, "Цель не найдена онлайн."))
            return
        if defender == attacker:
            self.send_player(attacker, self.render_ascii_screen(attacker, "Нельзя атаковать самого себя."))
            return
        if defender.current_room != "arena":
            self.send_player(attacker, self.render_ascii_screen(attacker, "Цель должна быть на Арене."))
            return
        if defender.state != PlayerState.EXPLORING:
            self.send_player(attacker, self.render_ascii_screen(attacker, "Цель уже находится в бою."))
            return
        battle = BattleSession(self, attacker, defender)
        self.battles.append(battle)
        battle.start()

    def _tick_battles(self) -> None:
        """Обновляет таймеры всех активных боев."""

        for battle in list(self.battles):
            battle.tick()

    def _disconnect(self, session: ClientSession, announce: bool = True) -> None:
        """Корректно закрывает клиентское подключение.

        Args:
            session: Клиентская сессия.
            announce: Нужно ли логировать отключение.
        """

        player = session.player
        if player is not None:
            battle = self._battle_by_player(player)
            if battle is not None:
                battle.force_disconnect(player)
            self.save_manager.request_save(player)
            self.players.pop(player.username, None)
        try:
            self.selector.unregister(session.sock)
        except Exception:
            pass
        self.clients.pop(session.sock, None)
        try:
            session.sock.shutdown(socket.SHUT_RDWR)
        except OSError as exc:
            if exc.errno not in (errno.ENOTCONN, errno.EBADF, errno.WSAENOTCONN if os.name == "nt" else errno.ENOTCONN):
                pass
        except AttributeError:
            pass
        session.sock.close()
        if announce:
            print(f"[disconnect] {session.address}")

    def _queue(self, session: ClientSession, text: str) -> None:
        """Добавляет UTF-8 текст в очередь отправки.

        Args:
            session: Клиентская сессия.
            text: Текст.
        """

        session.output_buffer += text.encode(self.encoding, errors="replace")
        self._update_interest(session)

    def _update_interest(self, session: ClientSession) -> None:
        """Обновляет маску selector для чтения/записи клиентского сокета.

        Args:
            session: Клиентская сессия.
        """

        events = selectors.EVENT_READ
        if session.output_buffer:
            events |= selectors.EVENT_WRITE
        try:
            self.selector.modify(session.sock, events, self._service_client)
        except (KeyError, ValueError, OSError):
            return

    def _session_by_player(self, player: Player) -> Optional[ClientSession]:
        """Находит клиентскую сессию по объекту игрока.

        Args:
            player: Игрок.

        Returns:
            ClientSession | None: Сессия или ``None``.
        """

        for session in self.clients.values():
            if session.player == player:
                return session
        return None

    def _battle_by_player(self, player: Player) -> Optional[BattleSession]:
        """Находит активный бой игрока.

        Args:
            player: Игрок.

        Returns:
            BattleSession | None: Бой или ``None``.
        """

        for battle in self.battles:
            if battle.contains(player):
                return battle
        return None

    def _player_by_name(self, username: str) -> Optional[Player]:
        """Находит игрока по имени без учета регистра.

        Args:
            username: Имя, введенное в команде атаки.

        Returns:
            Player | None: Игрок онлайн или ``None``.
        """

        wanted = username.casefold()
        for online_name, player in self.players.items():
            if online_name.casefold() == wanted:
                return player
        return None

    @staticmethod
    def _normalize_direction(direction: str) -> str:
        """Нормализует английские алиасы направлений.

        Args:
            direction: Направление пользователя.

        Returns:
            str: Русское направление.
        """

        return {
            "north": "север",
            "south": "юг",
            "east": "восток",
            "west": "запад",
        }.get(direction, direction)

    @staticmethod
    def _build_world() -> Dict[str, Room]:
        """Создает демонстрационную карту мира.

        Returns:
            dict[str, Room]: Комнаты игрового мира.
        """

        return {
            "square": Room(
                "square",
                "Площадь",
                "Каменная площадь поселения. На севере слышен звон оружия, на востоке пахнет элем.",
                {"север": "arena", "восток": "tavern"},
            ),
            "arena": Room(
                "arena",
                "Арена",
                "Песок под ногами испещрен следами дуэлей. Здесь можно атаковать других игроков.",
                {"юг": "square"},
            ),
            "tavern": Room(
                "tavern",
                "Таверна",
                "Теплая таверна с лекарем у очага. Проигравшие в бою приходят в себя именно здесь.",
                {"запад": "square"},
            ),
        }

    @staticmethod
    def _help_text() -> str:
        """Возвращает справку по доступным командам.

        Returns:
            str: Текст справки.
        """

        return (
            "\nКоманды: осмотреться, статус, кто, север, юг, восток, запад, "
            "атаковать <имя>, помощь, выход.\n"
            "В бою: удар, лечиться, сдаться.\n"
        )


def run_self_tests() -> None:
    """Запускает минимальные встроенные тесты без внешних зависимостей.

    Raises:
        AssertionError: Если один из тестов не прошел.
    """

    with tempfile.TemporaryDirectory() as tmp:
        manager = TransactionalSaveManager(save_dir=tmp)
        player = Player("Tester", hp=77, gold=42)
        manager.request_save(player)
        manager.shutdown()
        verifier = TransactionalSaveManager(save_dir=tmp)
        try:
            restored = verifier.load_player("Tester")
            assert restored is not None
            assert restored.username == "Tester"
            assert restored.hp == 77
            assert restored.gold == 42
        finally:
            verifier.shutdown()

    server = MUDServer(save_dir=tempfile.mkdtemp())
    try:
        alice = Player("Alice", current_room="arena")
        bob = Player("Bob", current_room="arena")
        dummy_sock = SimpleNamespace()
        server.clients = {}
        battle = BattleSession(server, alice, bob)
        assert battle.current() == alice
        battle.handle_command(alice, "удар")
        assert bob.hp < MAX_HP
        assert battle.current() == bob
        assert "#" in server.render_status(alice)
        assert "VIKING MUD RPG" in server.render_ascii_screen(alice)
    finally:
        server.save_manager.shutdown()
        try:
            server.selector.close()
        except Exception:
            pass
    print("SELF-TEST OK")


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Разбирает аргументы командной строки.

    Args:
        argv: Список аргументов или ``None`` для ``sys.argv``.

    Returns:
        argparse.Namespace: Настройки запуска.
    """

    parser = argparse.ArgumentParser(description="Viking MUD RPG server")
    parser.add_argument("--host", default="127.0.0.1", help="Адрес прослушивания")
    parser.add_argument("--port", type=int, default=4000, help="TCP-порт")
    parser.add_argument("--save-dir", default="saves", help="Каталог сохранений")
    parser.add_argument(
        "--encoding",
        default="utf-8",
        help="Кодировка клиента: utf-8 для современных клиентов, cp866 для Windows Telnet",
    )
    parser.add_argument("--self-test", action="store_true", help="Запустить встроенные тесты")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    """Точка входа приложения.

    Args:
        argv: Аргументы командной строки.

    Returns:
        int: Код завершения процесса.
    """

    args = parse_args(argv)
    if args.self_test:
        run_self_tests()
        return 0
    server = MUDServer(host=args.host, port=args.port, save_dir=args.save_dir, encoding=args.encoding)

    def handle_stop(_signum: int, _frame: object) -> None:
        """Запрашивает остановку сервера по сигналу ОС."""

        server.stop()

    signal.signal(signal.SIGINT, handle_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_stop)
    server.start()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
