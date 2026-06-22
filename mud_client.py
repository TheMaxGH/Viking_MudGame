#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Терминальный ASCII-клиент для Viking MUD RPG.

Клиент заменяет обычный telnet: он всегда говорит с сервером в выбранной
кодировке, включает ANSI-escape в Windows Terminal и дает roguelike-управление
одной клавишей. Сервер остается сетевым MUD-сервером, а этот файл является
тонким терминальным фронтендом без внешних зависимостей.
"""

from __future__ import annotations

import argparse
import os
import select
import socket
import sys
import threading
import time
from typing import Dict, Optional


KEY_COMMANDS: Dict[str, str] = {
    "w": "north",
    "W": "north",
    "ц": "north",
    "Ц": "north",
    "\x1b[A": "north",
    "s": "south",
    "S": "south",
    "ы": "south",
    "Ы": "south",
    "\x1b[B": "south",
    "a": "west",
    "A": "west",
    "ф": "west",
    "Ф": "west",
    "\x1b[D": "west",
    "d": "east",
    "D": "east",
    "в": "east",
    "В": "east",
    "\x1b[C": "east",
    "h": "hit",
    "H": "hit",
    "р": "hit",
    "Р": "hit",
    "f": "hit",
    "F": "hit",
    "а": "hit",
    "А": "hit",
    "г": "hit",
    "Г": "hit",
    "e": "heal",
    "E": "heal",
    "у": "heal",
    "У": "heal",
    "y": "surrender",
    "Y": "surrender",
    "н": "surrender",
    "Н": "surrender",
    "m": "map",
    "M": "map",
    "ь": "map",
    "Ь": "map",
    "r": "redraw",
    "R": "redraw",
    "к": "redraw",
    "К": "redraw",
    "x": "status",
    "X": "status",
    "ч": "status",
    "Ч": "status",
    "o": "who",
    "O": "who",
    "щ": "who",
    "Щ": "who",
    "?": "help",
}


def enable_windows_terminal() -> None:
    """Включает UTF-8 и ANSI-последовательности в Windows Terminal.

    Raises:
        Не выбрасывает исключения наружу: если терминал не поддерживает режим,
        клиент продолжит работу в обычном текстовом выводе.
    """

    if os.name != "nt":
        return
    os.system("chcp 65001 > nul")
    try:
        import ctypes

        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-11)
        mode = ctypes.c_uint32()
        if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            kernel32.SetConsoleMode(handle, mode.value | 0x0004)
    except Exception:
        return


def send_line(sock: socket.socket, text: str, encoding: str) -> None:
    """Отправляет строковую команду серверу.

    Args:
        sock: TCP-сокет.
        text: Команда без завершающего перевода строки.
        encoding: Кодировка протокола.
    """

    sock.sendall((text + "\n").encode(encoding, errors="replace"))


def safe_send_line(sock: socket.socket, text: str, encoding: str, stop_event: threading.Event) -> bool:
    """Безопасно отправляет команду и сообщает об обрыве соединения.

    Args:
        sock: TCP-сокет.
        text: Команда без ``\\n``.
        encoding: Кодировка протокола.
        stop_event: Флаг завершения клиента.

    Returns:
        bool: ``True``, если команда отправлена.
    """

    try:
        send_line(sock, text, encoding)
        return True
    except OSError as exc:
        print(f"\n[клиент] Соединение с сервером закрыто: {exc}\n")
        stop_event.set()
        return False


def receive_loop(sock: socket.socket, encoding: str, stop_event: threading.Event) -> None:
    """Постоянно читает сервер и печатает ANSI-экран в терминал.

    Args:
        sock: TCP-сокет.
        encoding: Кодировка протокола.
        stop_event: Флаг завершения клиента.
    """

    while not stop_event.is_set():
        try:
            chunk = sock.recv(8192)
        except socket.timeout:
            continue
        except OSError:
            break
        if not chunk:
            print("\n[клиент] Сервер закрыл соединение.\n")
            break
        sys.stdout.write(chunk.decode(encoding, errors="replace"))
        sys.stdout.flush()
    stop_event.set()


def wait_for_first_screen(sock: socket.socket, timeout: float = 1.0) -> None:
    """Дает серверу короткое время прислать приветствие перед отправкой имени.

    Args:
        sock: TCP-сокет.
        timeout: Максимальное ожидание в секундах.
    """

    end = time.monotonic() + timeout
    while time.monotonic() < end:
        readable, _, _ = select.select([sock], [], [], 0.05)
        if readable:
            return


def read_key() -> str:
    """Читает одну клавишу в raw-режиме.

    Returns:
        str: Символ, escape-последовательность стрелки или пустая строка.
    """

    if os.name == "nt":
        import msvcrt

        char = msvcrt.getwch()
        if char in ("\x00", "\xe0"):
            code = msvcrt.getwch()
            return {
                "H": "\x1b[A",
                "P": "\x1b[B",
                "K": "\x1b[D",
                "M": "\x1b[C",
            }.get(code, "")
        return char

    import termios
    import tty

    fd = sys.stdin.fileno()
    old = termios.tcgetattr(fd)
    try:
        tty.setraw(fd)
        first = sys.stdin.read(1)
        if first == "\x1b":
            rest = sys.stdin.read(2)
            return first + rest
        return first
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old)


def prompt_line(prompt: str) -> str:
    """Читает обычную строку даже после raw-клавиш.

    Args:
        prompt: Подсказка ввода.

    Returns:
        str: Введенная строка без ``\\n``.
    """

    sys.stdout.write(prompt)
    sys.stdout.flush()
    if os.name == "nt":
        import msvcrt

        chars = []
        while True:
            char = msvcrt.getwch()
            if char in ("\r", "\n"):
                sys.stdout.write("\n")
                sys.stdout.flush()
                return "".join(chars).strip()
            if char == "\x03":
                raise KeyboardInterrupt
            if char == "\b":
                if chars:
                    chars.pop()
                    sys.stdout.write("\b \b")
                    sys.stdout.flush()
                continue
            chars.append(char)
            sys.stdout.write(char)
            sys.stdout.flush()
    return sys.stdin.readline().strip()


def command_loop(sock: socket.socket, encoding: str, stop_event: threading.Event) -> None:
    """Обрабатывает roguelike-клавиши и отправляет команды серверу.

    Args:
        sock: TCP-сокет.
        encoding: Кодировка протокола.
        stop_event: Флаг завершения.
    """

    while not stop_event.is_set():
        key = read_key()
        if not key:
            continue
        if key in ("\x03", "\x04"):
            safe_send_line(sock, "quit", encoding, stop_event)
            stop_event.set()
            break
        if key in ("\r", "\n", ":", "/"):
            command = prompt_line("команда> ")
            if command:
                safe_send_line(sock, command, encoding, stop_event)
            continue
        if key in ("q", "Q"):
            safe_send_line(sock, "quit", encoding, stop_event)
            stop_event.set()
            break
        if key in ("t", "T", "е", "Е"):
            target = prompt_line("цель> ")
            if target:
                safe_send_line(sock, f"attack {target}", encoding, stop_event)
            continue
        command = KEY_COMMANDS.get(key)
        if command:
            safe_send_line(sock, command, encoding, stop_event)


def parse_args() -> argparse.Namespace:
    """Разбирает параметры командной строки.

    Returns:
        argparse.Namespace: Настройки клиента.
    """

    parser = argparse.ArgumentParser(description="ASCII client for Viking MUD RPG")
    parser.add_argument("--host", default="127.0.0.1", help="Адрес MUD-сервера")
    parser.add_argument("--port", type=int, default=4000, help="TCP-порт MUD-сервера")
    parser.add_argument("--name", default="", help="Имя игрока")
    parser.add_argument("--encoding", default="utf-8", help="Кодировка протокола")
    return parser.parse_args()


def main() -> int:
    """Точка входа клиента.

    Returns:
        int: Код завершения процесса.
    """

    args = parse_args()
    enable_windows_terminal()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8", errors="replace")

    name: Optional[str] = args.name.strip() or input("Player name: ").strip()
    if not name:
        print("Player name is required.")
        return 2

    stop_event = threading.Event()
    with socket.create_connection((args.host, args.port), timeout=10) as sock:
        sock.settimeout(None)
        wait_for_first_screen(sock)
        receiver = threading.Thread(target=receive_loop, args=(sock, args.encoding, stop_event), daemon=True)
        receiver.start()
        send_line(sock, name, args.encoding)
        print(
            "\nУправление: WASD/стрелки - ходить | H/F - удар | E - лечиться | "
            "T - выбрать цель | X - статус | O - кто онлайн | M - карта | : - команда | Q - выход\n"
        )
        try:
            command_loop(sock, args.encoding, stop_event)
        except KeyboardInterrupt:
            send_line(sock, "quit", args.encoding)
        finally:
            stop_event.set()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
