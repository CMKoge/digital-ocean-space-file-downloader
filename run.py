#!/usr/bin/env python3
"""
run.py — Bootstrap Launcher for DO Space Downloader
====================================================
Run this file first. It will:
  1. Check for Python 3.7+
  2. Create a virtual environment (.venv) if one doesn't exist
  3. Install required dependencies into the venv
  4. Launch the main downloader in a new terminal window (Windows/Linux/macOS)

Usage:
    python run.py
"""

import sys
import os
import subprocess
import platform

# ── Minimum Python version ───────────────────────────────────────────────────
MIN_PYTHON = (3, 7)
if sys.version_info < MIN_PYTHON:
    sys.exit(f"ERROR: Python {MIN_PYTHON[0]}.{MIN_PYTHON[1]}+ is required. "
             f"You have {platform.python_version()}.")

SCRIPT_DIR   = os.path.dirname(os.path.abspath(__file__))
VENV_DIR     = os.path.join(SCRIPT_DIR, ".venv")
MAIN_SCRIPT  = os.path.join(SCRIPT_DIR, "do_downloader.py")
REQUIREMENTS = ["boto3", "botocore", "tqdm", "colorama"]

# ── Helpers ───────────────────────────────────────────────────────────────────
def is_windows():
    return platform.system() == "Windows"

def venv_python():
    """Return path to the venv Python executable."""
    if is_windows():
        return os.path.join(VENV_DIR, "Scripts", "python.exe")
    return os.path.join(VENV_DIR, "bin", "python")

def venv_pip():
    if is_windows():
        return os.path.join(VENV_DIR, "Scripts", "pip.exe")
    return os.path.join(VENV_DIR, "bin", "pip")

def create_venv():
    print("[bootstrap] Creating virtual environment …")
    subprocess.check_call([sys.executable, "-m", "venv", VENV_DIR])
    print("[bootstrap] Virtual environment created.")

def install_requirements():
    print("[bootstrap] Installing dependencies …")
    subprocess.check_call(
        [venv_pip(), "install", "--upgrade", "pip", "--quiet"]
    )
    subprocess.check_call(
        [venv_pip(), "install"] + REQUIREMENTS + ["--quiet"]
    )
    print("[bootstrap] All dependencies installed.")

def launch_in_terminal():
    """Open a new terminal window and run the downloader inside the venv."""
    python_exe  = venv_python()
    system      = platform.system()

    if system == "Windows":
        # start a new cmd window that stays open after script finishes
        cmd = f'start cmd /K "{python_exe}" "{MAIN_SCRIPT}"'
        subprocess.Popen(cmd, shell=True, cwd=SCRIPT_DIR)

    elif system == "Darwin":  # macOS
        apple_script = (
            f'tell application "Terminal" to do script '
            f'"\\"{python_exe}\\" \\"{MAIN_SCRIPT}\\""'
        )
        subprocess.Popen(["osascript", "-e", apple_script])

    else:  # Linux — try common terminal emulators in order
        terminals = [
            ["gnome-terminal", "--", python_exe, MAIN_SCRIPT],
            ["xterm", "-hold", "-e", python_exe, MAIN_SCRIPT],
            ["konsole", "--noclose", "-e", python_exe, MAIN_SCRIPT],
            ["xfce4-terminal", "--hold", "-e",
             f"{python_exe} {MAIN_SCRIPT}"],
            ["lxterminal", "-e", f"{python_exe} {MAIN_SCRIPT}"],  # noqa: F541
        ]
        launched = False
        for term_cmd in terminals:
            try:
                subprocess.Popen(term_cmd, cwd=SCRIPT_DIR)
                launched = True
                break
            except FileNotFoundError:
                continue

        if not launched:
            # Fall back: run in the SAME terminal if no GUI terminal found
            print("[bootstrap] No GUI terminal found — running inline.")
            subprocess.call([python_exe, MAIN_SCRIPT])
            return

    print("[bootstrap] Downloader launched in a new terminal window.")

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    print("=" * 60)
    print("  DO Space Downloader — Bootstrap")
    print("=" * 60)

    # 1. Create venv if missing
    if not os.path.isdir(VENV_DIR):
        create_venv()
    else:
        print("[bootstrap] Virtual environment already exists.")

    # 2. Always ensure latest deps are installed
    install_requirements()

    # 3. Launch downloader in new terminal
    launch_in_terminal()

if __name__ == "__main__":
    main()
