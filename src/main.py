import logging
from pyspark.sql import SparkSession

from extract import Extractor
from transform import Transformer
from load import Loader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

API_URL = "http://127.0.0.1:5000"


class Pipeline:
    def __init__(self, api_url: str):
        self.spark = (
            SparkSession.builder
            .appName("pipeline")
            .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
            .getOrCreate()
        )
        self.extractor = Extractor(base_url=api_url)
        self.transformer = Transformer(spark=self.spark)
        self.loader = Loader()

    def run(self) -> None:    
        try:
            self.extractor.fetch_api()
            
            cafes_df = self.transformer.transform_cafe_table("data/cafes.csv")
            logger.info("Transformacão da tabela `cafe` finalizada")            
            self.loader.truncate_data("cafes_table", cafes_df)
            logger.info("Tabela `cafe` carregada")
            
            menu_items_df = self.transformer.transform_menu_items_table("data/menu_items.csv")
            logger.info("Transformacão da tabela `menu_item` finalizada")            
            self.loader.truncate_data("menu_items", menu_items_df)
            logger.info("Tabela `menu_items` carregada")
            
            orders_df = self.transformer.transform_orders_table("data/orders_data.json")
            logger.info("Transformacão da tabela `sales_orders` finalizada")
            self.loader.append_data("orders_table", orders_df)
            logger.info("Tabela `orders_table` carregada")
            
            orders_items_df = self.transformer.transform_orders_items_table("data/orders_items_data.json")
            logger.info("Transformacão da tabela `orders_items` finalizada")
            self.loader.append_data("orders_items_table", orders_items_df)
            logger.info("Tabela `orders_items_table` carregada")

            logger.info("Pipeline finalizada com sucesso")
        
        except Exception as e:
            logging.error(f" ERRO na pipeline: {e}")

            import traceback
            traceback.print_exc()

if __name__ == "__main__":
    pipeline = Pipeline(api_url=API_URL)
    pipeline.run()