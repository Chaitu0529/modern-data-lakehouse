from fastapi.testclient import TestClient
from api.main import app

client = TestClient(app)
print(client.get('/health').status_code)
print(client.get('/weather/health').status_code)
