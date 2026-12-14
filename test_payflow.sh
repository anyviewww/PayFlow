#!/usr/bin/env bash

# Автоматическое тестирование PayFlow API
# Запуск: bash test_payflow.sh

set -u

url=http://127.0.0.1:8000/api/v1/payments
auth="X-API-Key: ${API_KEY:-local-dev-key}"
id=$(cat /proc/sys/kernel/random/uuid)
hook=http://receiver:8080/hook

total=0
failed=0

# Проверка HTTP-кода ответа
check() {
    local expected=$1 title=$2 response
    shift 2

    ((++total))

    response=$(curl -q -sS --max-time 10 \
        -w '\n%{http_code}' "$@") || {
        echo "Ошибка соединения. Проверь запуск PayFlow на порту 8000."
        exit 2
    }

    local code=${response##*$'\n'}

    printf '%02d. %s — ожидалось %s, получено %s ' \
        "$total" "$title" "$expected" "$code"

    if [[ $code == "$expected" ]]; then
        echo "✅ OK"
    else
        ((++failed))
        echo "❌ ОШИБКА"
        echo "${response%$'\n'*}"
    fi
}

# Отправка POST-запроса
post() {
    local headers=(
        -H "$auth"
        -H 'Content-Type: application/json'
    )

    [[ -z $3 ]] || headers+=(
        -H "Idempotency-Key: $id-$3"
    )

    check "$1" "$2" "$url" "${headers[@]}" -d \
        "{
            \"amount\":\"$4\",
            \"currency\":\"$5\",
            \"description\":\"Тест PayFlow\",
            \"webhook_url\":\"$6\"
        }"
}

echo "=========================================="
echo "       ТЕСТИРОВАНИЕ PAYFLOW API"
echo "=========================================="
echo

# 1. Корректное создание платежа
# Ожидается 202 Accepted

post 202 'Корректный платёж' order 100.00 RUB "$hook"

# 2. Неверный API-ключ
# Ожидается 401 Unauthorized

check 401 'Неверный API-ключ' \
    "$url/$id" -H "$auth-invalid"

# 3. Отсутствует API-ключ
# Ожидается 401 Unauthorized

check 401 'Нет API-ключа' "$url/$id"

# 4. Несуществующий платёж
# Ожидается 404 Not Found

check 404 'Несуществующий платёж' \
    "$url/$id" -H "$auth"

# 5. Повторный Idempotency-Key с другой суммой
# Ожидается 409 Conflict

post 409 'Тот же ключ, другая сумма' \
    order 200.00 RUB "$hook"

# 6. Отсутствует Idempotency-Key
# Ожидается 422 Unprocessable Entity

post 422 'Нет Idempotency-Key' \
    '' 100.00 RUB "$hook"

# 7. Отрицательная сумма
# Ожидается 422 Unprocessable Entity

post 422 'Отрицательная сумма' \
    negative -500.00 RUB "$hook"

# 8. Нулевая сумма
# Ожидается 422 Unprocessable Entity

post 422 'Нулевая сумма' \
    zero 0 RUB "$hook"

# 9. Неподдерживаемая валюта
# Ожидается 422 Unprocessable Entity

post 422 'Валюта BTC' \
    currency 100.00 BTC "$hook"

# 10. Более двух знаков после точки
# Ожидается 422 Unprocessable Entity

post 422 'Три знака после точки' \
    precision 100.555 RUB "$hook"

# 11. Некорректный webhook URL
# Ожидается 422 Unprocessable Entity

post 422 'Неверный URL' \
    url 100.00 RUB invalid

# Итоговый отчёт

echo
echo "=========================================="
echo "           РЕЗУЛЬТАТЫ ТЕСТОВ"
echo "=========================================="
echo "Всего тестов: $total"
echo "Успешно:      $((total-failed))"
echo "Ошибок:       $failed"
echo "=========================================="

if ((failed == 0)); then
    echo "✅ ВСЕ ТЕСТЫ ПРОЙДЕНЫ"
    exit 0
else
    echo "❌ ЕСТЬ ОШИБКИ"
    exit 1
fi
