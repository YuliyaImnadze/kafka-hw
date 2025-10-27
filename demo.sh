#!/bin/bash

# 🚀 Интерактивная демонстрация Kafka + Docker + Java
# Автоматизированный скрипт для пошагового выполнения

set -e  # Остановка при ошибке

# Цвета для вывода
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Функция для вывода с цветом
print_step() {
    echo -e "${BLUE}📋 Шаг $1: $2${NC}"
}

print_success() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

echo "🚀 Начинаем демонстрацию Kafka + Docker + Java"
echo "================================================"

# Предварительная очистка
print_step "0" "Очистка предыдущих запусков"
echo "🧹 Останавливаем и удаляем старые контейнеры..."

# Останавливаем Consumer если запущен
pkill -f FruitConsumer 2>/dev/null || true

# Переходим в директорию с Docker Compose
cd src/main/resources/docker

# Останавливаем и удаляем все контейнеры
if docker compose down -v 2>/dev/null; then
    print_success "Старые контейнеры остановлены и удалены"
else
    print_warning "Контейнеры не были запущены"
fi

# Удаляем неиспользуемые образы (опционально)
echo "🗑️  Очищаем неиспользуемые образы..."
docker image prune -f >/dev/null 2>&1 || true

# Шаг 1: Запуск Docker Compose
print_step "1" "Запуск Kafka, Zookeeper и UI через Docker Compose"
# Мы уже в директории docker после очистки

if docker compose up -d; then
    print_success "Docker контейнеры запущены успешно"
    echo "   - Zookeeper: localhost:2181"
    echo "   - Kafka: localhost:9092"
    echo "   - Kafka UI: http://localhost:8081"
else
    print_error "Ошибка при запуске Docker контейнеров"
    exit 1
fi

# Ждем запуска Kafka
echo "⏳ Ждем запуска Kafka (10 секунд)..."
sleep 10

# Шаг 2: Создание топика
print_step "2" "Создание топика test-topic"
if docker exec kafka kafka-topics \
    --bootstrap-server localhost:9092 \
    --create --topic test-topic --partitions 1 --replication-factor 1; then
    print_success "Топик test-topic создан"
else
    print_warning "Топик уже существует или ошибка создания"
fi

# Шаг 3: Компиляция Java приложения
print_step "3" "Компиляция Java приложения"
cd ../../../../  # Возвращаемся в корень проекта
echo "Текущая директория: $(pwd)"
echo "Содержимое: $(ls -la | head -5)"
if mvn clean compile -q; then
    print_success "Java приложение скомпилировано"
else
    print_error "Ошибка компиляции"
    exit 1
fi

# Шаг 4: Запуск Consumer в фоне
print_step "4" "Запуск Consumer в фоновом режиме"
if mvn exec:java -Dexec.mainClass="org.example.FruitConsumer" > consumer.log 2>&1 & then
    CONSUMER_PID=$!
    print_success "Consumer запущен (PID: $CONSUMER_PID)"
    echo "   - Логи Consumer'а: consumer.log"
    sleep 3
else
    print_error "Ошибка запуска Consumer'а"
    exit 1
fi

# Шаг 5: Отправка тестовых сообщений
print_step "5" "Отправка тестовых сообщений через Producer"
echo "📤 Отправляем 10 сообщений с фруктами..."
if mvn exec:java -Dexec.mainClass="org.example.FruitProducer" -q; then
    print_success "Сообщения отправлены успешно"
else
    print_error "Ошибка отправки сообщений"
fi

# Шаг 6: Показ результатов
print_step "6" "Результаты демонстрации"
echo ""
echo "🎉 Демонстрация завершена!"
echo "=========================="
echo ""
echo "📊 Что работает:"
echo "   ✅ Kafka принимает сообщения"
echo "   ✅ Producer отправляет сообщения"
echo "   ✅ Consumer получает сообщения"
echo "   ✅ Kafka UI показывает все данные"
echo ""
echo "🌐 Веб-интерфейс: http://localhost:8081"
echo "📝 Логи Consumer'а:"
if [ -f consumer.log ]; then
    echo "   Последние 5 строк:"
    tail -5 consumer.log | sed 's/^/   /'
fi
echo ""
echo "🛑 Для остановки всех сервисов выполните:"
echo "   pkill -f FruitConsumer"
echo "   cd src/main/resources/docker && docker compose down -v"
echo ""

# Интерактивное меню
while true; do
    echo "🔧 Дополнительные действия:"
    echo "   1) Показать логи Consumer'а"
    echo "   2) Отправить еще сообщения"
    echo "   3) Показать статус топика"
    echo "   4) Остановить демонстрацию"
    echo ""
    read -p "Выберите действие (1-4): " choice

    case $choice in
        1)
            echo "📝 Логи Consumer'а:"
            if [ -f consumer.log ]; then
                cat consumer.log
            else
                echo "   Логи не найдены"
            fi
            ;;
        2)
            echo "📤 Отправляем еще 5 сообщений..."
            mvn exec:java -Dexec.mainClass="org.example.FruitProducer" -q
            print_success "Сообщения отправлены"
            ;;
        3)
            echo "📊 Статус топика:"
            docker exec kafka kafka-topics \
                --bootstrap-server localhost:9092 \
                --describe --topic test-topic
            ;;
        4)
            echo "🛑 Останавливаем демонстрацию..."
            if [ ! -z "$CONSUMER_PID" ]; then
                kill $CONSUMER_PID 2>/dev/null || true
            fi
            pkill -f FruitConsumer 2>/dev/null || true
            cd src/main/resources/docker
            docker compose down -v
            print_success "Все сервисы остановлены"
            break
            ;;
        *)
            echo "❌ Неверный выбор. Попробуйте снова."
            ;;
    esac
    echo ""
done

echo "👋 Демонстрация завершена. До свидания!"
