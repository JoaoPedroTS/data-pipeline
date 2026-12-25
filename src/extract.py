import requests
import json
from pathlib import Path
import logging

class Extractor:
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.logger = logging.getLogger(self.__class__.__name__)

    def _save_json(self, path: str, content: dict) -> None:
        output_path = Path(path)
        output_path.parent.mkdir(parents=True, exist_ok=True)

        with open(output_path, "w") as f:
            json.dump(content, f, indent=2)

        self.logger.info(f"Arquivo salvo em: {output_path}")

    def fetch_api(self, endpoint: str = "") -> dict:
        url = f"{self.base_url}/{endpoint}".strip("/")
        
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            if not data:
                self.logger.warning("Nenhum dado retornado")
                return {}

            orders_data = data.get('order')
            self.logger.info(f"Venda: {orders_data}")
            self._save_json("data/orders_data.json", orders_data)

            orders_items_data = data.get("items", [])
            self.logger.info("Itens da venda:")
            for item in orders_items_data:
                self.logger.info(item)
            self._save_json("data/orders_items_data.json", orders_items_data)
            
            return data
        
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Erro inesperado: {e}")

            return {}