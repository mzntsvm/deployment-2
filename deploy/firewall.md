# Файрвол

Прямой доступ к сервисам извне закрыт, открыт только контроллер.

## ВМ с агентом (CONTROLLER_IP — адрес контроллера)
```bash
sudo ufw default deny incoming
sudo ufw allow 22/tcp
sudo ufw allow from CONTROLLER_IP to any port 9000 proto tcp        # API агента
sudo ufw allow from CONTROLLER_IP to any port 8001:8999 proto tcp   # реплики СПП
sudo ufw enable
```

## ВМ с контроллером
```bash
sudo ufw default deny incoming
sudo ufw allow 22/tcp
sudo ufw allow 8080/tcp     # единственная точка входа снаружи
sudo ufw enable
```
Если контроллер и агент на одной ВМ, объедините правила.
