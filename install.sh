#!/bin/bash
set -e

echo "🔹 Atualizando pacotes do sistema..."
sudo apt-get update -y

echo "🔹 Instalando dependências do sistema (Python, pip, Docker, etc.)..."
sudo apt-get install -y python3 python3-pip docker.io docker-compose

echo "🔹 Instalando dependências Python..."
pip3 install --upgrade pip
pip3 install -r requirements.txt

echo "✅ Instalação concluída!"
echo "Para rodar o Airflow em Docker: docker-compose up -d"
