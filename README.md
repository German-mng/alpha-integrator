# Интегратор каталога и заказов — «Альфа»

Учебный прототип взаимодействия трёх HTTP-сервисов: каталога, заказов и интегратора.

## Подготовка окружения

Python 3.11 или новее. Из корня проекта:

```bash
python -m venv .venv
```

Windows PowerShell: `.\.venv\Scripts\Activate.ps1`
Если PowerShell блокирует активацию, после создания окружения используйте `.\.venv\Scripts\python.exe` вместо `python` во всех командах ниже.

Linux/macOS: `source .venv/bin/activate`

```bash
python -m pip install -r requirements.txt
```

## Запуск

Выполните по одной команде в трёх отдельных терминалах из корня проекта с активированным окружением.

```bash
python -m uvicorn catalog.app:app --host 127.0.0.1 --port 8001
python -m uvicorn orders.app:app --host 127.0.0.1 --port 8002
python -m uvicorn integrator.app:app --host 127.0.0.1 --port 8000
```

Форма доступна на http://127.0.0.1:8000, Swagger — на http://127.0.0.1:8000/docs. Интегратор автоматически создаёт файл `logs/integration.log`.

## Испытания и сброс

```bash
python -m pytest -q
```

Тесты самостоятельно запускают сервисы на временных портах. Чтобы сбросить тестовые остатки, заказы и ключи операций, остановите все три сервиса и запустите их снова. Лог сохраняется между перезапусками.
