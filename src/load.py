import os
from pathlib import Path
from dotenv import load_dotenv

class Loader:
    def __init__(self):
        self._load_env()
        self.jdbc_url, self.properties = self._build_connection()

    def _load_env(self) -> None:
        env_path = Path(__file__).resolve().parent.parent/ "config" / ".env"
        load_dotenv(env_path)

        self.user = os.getenv("DATABASE_USER")
        self.password = os.getenv("DATABASE_PASSWORD")
        self.database = os.getenv("DATABASE")
        self.host = os.getenv("DATABAES_HOST", "host.docker.internal")

        if not all([self.user, self.password, self.database]):
            raise ValueError("Variáveis de ambiente do banco não definidas")
        
    def _build_connection(self) -> tuple[str, dict]:
        jdbc_url = f"jdbc:postgresql://{self.host}:5432/{self.database}"
        properties = {
            "user": self.user,
            "password": self.password,
            "driver": "org.postgresql.Driver"
        }
        return jdbc_url, properties

    def append_data(self, table_name: str, df) -> None:
        (
            df.write
            .mode("append")
            .jdbc(
                url=self.jdbc_url,
                table=table_name,
                properties=self.properties
            )
        )

    def truncate_data(self, table_name: str, df) -> None:
        (
            df.write
            .mode("overwrite")
            .option("truncate", "true")
            .jdbc(
                url=self.jdbc_url,
                table=table_name,
                properties=self.properties
            )
        )
