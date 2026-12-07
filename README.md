ЗАПУСК 
(trap 'kill 0' EXIT; TOKEN=secret python3 agent.py & sleep 1; HOSTS=127.0.0.1:9000 TOKEN=secret DESIRED=2 python3 controller.py)
