#!/usr/bin/env bash
# Полная установка на свой сервер (с root).
# На BotHost/хостингах без root нужен только pip — см. README.
set -e
apt-get update -qq
apt-get install -y --no-install-recommends \
    ffmpeg poppler-utils tesseract-ocr tesseract-ocr-rus
pip install -r requirements.txt
echo "Готово. Не забудьте .env (см. sources/.env.example)"
