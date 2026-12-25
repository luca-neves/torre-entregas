# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze e prata
# MAGIC Bronze guarda o CSV como veio, tudo em texto. Prata tem uma linha por pedido, tipada, com as três etapas do ciclo:
# MAGIC **cozinha** (criado → pronto), **espera** (pronto → saiu) e **rua** (saiu → entregue).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("esquema", "entregas")
esquema = f"{dbutils.widgets.get('catalogo')}.{dbutils.widgets.get('esquema')}"
volume = f"/Volumes/{esquema.replace('.', '/')}/bruto"

ARQUIVOS = {"orders": "pedidos", "deliveries": "entregas", "drivers": "entregadores", "stores": "lojas", "hubs": "hubs", "channels": "canais"}

for arquivo, tabela in ARQUIVOS.items():
    (spark.read.option("header", True).option("encoding", "ISO-8859-1").csv(f"{volume}/{arquivo}.csv")
     .withColumn("_carregado_em", F.current_timestamp())
     .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{esquema}.bronze_{tabela}"))

# COMMAND ----------

def momento(coluna):
    # vazio é etapa não registrada; texto preenchido em outro formato quebra a carga, em vez de virar nulo calado
    return F.to_timestamp(F.nullif(F.trim(coluna), F.lit("")), "M/d/yyyy h:mm:ss a")

def minutos(inicio, fim):
    return (F.col(fim).cast("long") - F.col(inicio).cast("long")) / 60.0

pedidos = spark.table(f"{esquema}.bronze_pedidos").select(
    F.col("order_id").cast("long").alias("id_pedido"),
    F.col("store_id").cast("long").alias("id_loja"),
    F.col("channel_id").cast("long").alias("id_canal"),
    F.col("delivery_order_id").cast("long").alias("id_entrega_pedido"),
    F.when(F.col("order_status") == "FINISHED", "Finalizado").when(F.col("order_status") == "CANCELED", "Cancelado").alias("situacao"),
    F.col("order_amount").cast("decimal(12,2)").alias("valor"),
    F.col("order_delivery_fee").cast("decimal(12,2)").alias("taxa_entrega"),
    F.col("order_delivery_cost").cast("decimal(12,2)").alias("custo_entrega"),
    momento("order_moment_created").alias("criado_utc"),
    momento("order_moment_ready").alias("pronto_utc"),
    momento("order_moment_delivering").alias("saiu_utc"),
    # só 19 mil pedidos trazem a hora da entrega; nos outros a finalização é o melhor fim disponível.
    # onde há as duas, a finalização vem 53 min depois na mediana, por isso a entrega tem preferência
    F.coalesce(momento("order_moment_delivered"), momento("order_moment_finished")).alias("entregue_utc"),
    F.nullif(F.trim("order_metric_cycle_time"), F.lit("")).cast("double").alias("ciclo_publicado"),
)

lojas = (spark.table(f"{esquema}.bronze_lojas").join(spark.table(f"{esquema}.bronze_hubs"), "hub_id")
         .select(F.col("store_id").cast("long").alias("id_loja"), F.col("store_name").alias("loja"),
                 F.when(F.col("store_segment") == "FOOD", "Restaurante").otherwise("Varejo").alias("segmento"),
                 F.col("hub_name").alias("hub"), F.regexp_replace(F.initcap("hub_city"), " De ", " de ").alias("cidade")))

canais = spark.table(f"{esquema}.bronze_canais").select(
    F.col("channel_id").cast("long").alias("id_canal"), F.col("channel_name").alias("canal"),
    F.when(F.col("channel_type") == "MARKETPLACE", "Marketplace").otherwise("Canal próprio").alias("tipo_canal"))

# um pedido pode ter mais de uma viagem: fica a última, e a quantidade vira coluna
ultima = Window.partitionBy("delivery_order_id").orderBy(F.col("delivery_id").cast("long").desc())
entregas = (spark.table(f"{esquema}.bronze_entregas").join(spark.table(f"{esquema}.bronze_entregadores"), "driver_id", "left")
            .withColumn("ordem", F.row_number().over(ultima))
            .withColumn("viagens", F.count("*").over(Window.partitionBy("delivery_order_id")))
            .where("ordem = 1")
            .select(F.col("delivery_order_id").cast("long").alias("id_entrega_pedido"), "viagens",
                    F.col("delivery_distance_meters").cast("long").alias("distancia_m"),
                    F.when(F.col("driver_modal") == "MOTOBOY", "Moto").when(F.col("driver_modal") == "BIKER", "Bicicleta").alias("veiculo"),
                    F.when(F.col("driver_type") == "FREELANCE", "Autônomo").when(F.col("driver_type") == "LOGISTIC OPERATOR", "Operador logístico").alias("vinculo")))

# COMMAND ----------

prata = (pedidos.join(lojas, "id_loja", "left").join(canais, "id_canal", "left").join(entregas, "id_entrega_pedido", "left")
    # a base não diz o fuso; o pico das 15h e das 22h só faz sentido em UTC (almoço ao meio-dia e jantar às 19h)
    .withColumn("criado_em", F.expr("criado_utc - INTERVAL 3 HOURS"))
    .withColumn("hora", F.hour("criado_em"))
    .withColumn("faixa_horaria", F.when(F.col("hora").between(5, 10), "Manhã").when(F.col("hora").between(11, 14), "Almoço")
                .when(F.col("hora").between(15, 17), "Tarde").otherwise("Jantar"))
    .withColumn("min_cozinha", minutos("criado_utc", "pronto_utc"))
    .withColumn("min_espera", minutos("pronto_utc", "saiu_utc"))
    .withColumn("min_rua", minutos("saiu_utc", "entregue_utc"))
    .withColumn("min_ciclo", minutos("criado_utc", "entregue_utc"))
    .withColumn("situacao_tempo", F.when(F.col("situacao") == "Cancelado", "Cancelado")
        .when(F.expr("pronto_utc is null or saiu_utc is null or entregue_utc is null"), "Etapa sem registro")
        .when(F.expr("min_cozinha < 0 or min_espera < 0 or min_rua < 0"), "Etapas fora de ordem")
        .otherwise("Válido")))

prata.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{esquema}.prata_pedido")
display(spark.table(f"{esquema}.prata_pedido").groupBy("situacao_tempo").count())
