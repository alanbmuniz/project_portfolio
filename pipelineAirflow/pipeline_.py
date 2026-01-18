
import argparse
import sys, json
import base64
from datetime import date, datetime, timedelta
from box import Box
from pyspark.sql import SparkSession, SQLContext, Window

# import datalake default libraries (pyfiles)
from datasuslake.utils.args import parse_args
from datasuslake.utils.inputs import InputsHandler
from datasuslake.utils.logger import DatalakeLogger
from datasuslake.utils.spark_iceberg_session import SparkSessionHandler
import pyspark.sql.functions as F


def parsed_args(args):
    """Parse command line parameters

    Args:
      args ([str]): command line parameters as list of strings

    Returns:
      :obj:`argparse.Namespace`: command line parameters namespace
    """
    parser = argparse.ArgumentParser(
        description="This is a pyspark scrpit to load data inside Redshift.")
    parser.add_argument(
		"--step", 
		choices=["extract", "transform", "load"], 
		required=True,
        help="choose the pipeline step to execute.")
    parser.add_argument(
        "-i",
        dest="inputs_path",
        help="Path to inputs file",
        default=None,
        metavar="STRING")
    parser.add_argument(
        "-d",
        dest="datalake_name",
        help="Datalake name",
        default=None,
        metavar="STRING")
    return parser.parse_known_args(args)

# -------------------------
# Decodifica senha em Base64 para string normal
# -------------------------
def pwdDecode(encoded_pwd: str) -> str:
	return base64.b64decode(encoded_pwd).decode("utf-8")

# -------------------------
# Função auxiliar 2025
# -------------------------
def get_weekly_partition(spark, base_path: str) -> str:
    """Procura parquet da segunda-feira atual ou da semana anterior."""
    today = datetime.now()
    # Segunda-feira da semana atual
    monday_this_week = today - timedelta(days=today.weekday())
    monday_prev_week = monday_this_week - timedelta(days=7)

    candidates = [
        monday_this_week.strftime("%Y-%m-%d"),
        monday_prev_week.strftime("%Y-%m-%d")
    ]

    for c in candidates:
        path = f"{base_path}/{c}/*.parquet"
        try:
            # tenta abrir só 1 registro para validar
            spark.read.parquet(path).limit(1).collect()
            print(f"Partição encontrada: {c}")
            return path
        except Exception:
            print(f"Nenhum arquivo encontrado em {c}")
            continue
		
    return None

# -------------------------
# Função comum de tratamento p/ 2020
# -------------------------
def tratamento_completo(df):
    return (
        df.withColumn("CAMPO_CPF", F.regexp_replace("CAMPO_CPF", "[^0123456789]", "")) \
          .withColumn("campo1", F.lit("")) \
          .withColumn("campo2", F.lit("")) \
          .withColumn("campo3", F.lit("")) \
          .withColumn("campo4", F.lit("")) \
          .withColumn("campo5", F.lit("")) \
          .withColumn("campo6", F.lit("")) \
          .withColumn("campo7", F.lit("")) \
          .withColumn("campo8", F.lit(""))
    )

# -------------------------
# Funções de tratamento p/ demais anos e 2025
# -------------------------
def tratamento_simples(df):

    return (
        df.withColumn("CAMPO_CPF", F.regexp_replace("CAMPO_CPF", "[^0123456789]", "")) \
        .withColumn("CAMPO1", F.col("CAMPO1").cast("string")) \
        .withColumn("CAMPO2", F.col("CAMPO2").cast("string")) \
        .withColumn("CAMPO3", F.col("CAMPO3").cast("string")) \
        .withColumn("CAMPO4", F.col("CAMPO4").cast("string")) \
        .withColumn("CAMPO5", F.col("CAMPO5").cast("string")) \
        .withColumn("CAMPO6", F.col("CAMPO6").cast("string")) \
        .withColumn("CAMPO7", F.col("CAMPO7").cast("string")) \
        .withColumn(
            "DT_INTERNA",
            F.date_format(
                F.to_date(F.col("DT_INTERNA"), "dd/MM/yyyy"),  # lê data BR corretamente
                "dd/MM/yyyy"                                   # formata para ISO
                ).cast("string")                               # garante tipo string (varchar)
            )
        .withColumn("CAMPO8", F.col("CAMPO8").cast("string")) \
        .withColumn("CAMPO9", F.col("CAMPO9").cast("string")) \
        .withColumn("CAMPO10", F.col("CAMPO10").cast("string")) \
        .withColumn("CAMPO11", F.col("CAMPO11").cast("string")) \
        .withColumn("CAMPO12", F.col("CAMPO12").cast("string")) \
        .withColumn("CAMPO13", F.col("CAMPO13").cast("string")) \
        .withColumn(
            "DT_DIGITA",
            F.date_format(
                F.to_date(F.col("DT_DIGITA"), "dd/MM/yyyy"),   # lê data BR corretamente
                "dd/MM/yyyy"                                   # formata para ISO
                ).cast("string")                               # garante tipo string (varchar)
            )
        .withColumn("CAMPO14", F.col("CAMPO14").cast("string")) \
        .withColumn("CAMPO15", F.col("CAMPO15").cast("string")) \
        .withColumn("CAMPO16", F.col("CAMPO16").cast("string")) \
        .withColumn("CAMPO17", F.col("CAMPO17").cast("string")) \
        .withColumn("CAMPO18", F.col("CAMPO18").cast("string")) \
        .withColumn("CAMPO19", F.col("CAMPO19").cast("string")) \
        .withColumn("CAMPO20", F.lit("")) \
        .withColumnRenamed("CAMPO21", "#CAMPO21")
    )


# Caminhos de origem e destino
bucket_csv = "s3://datalake-sa-east-csv"
bucket_parquet = "s3://datalake-sa-east-parquet"
tm_1 = "s3://datalake-sa-east-tm1"
tm_2 = "s3://datalake-sa-east-tm2"
sql_join_ = "s3://datalake-sa-east-sql"
LocalTempNoS3 = "s3://datalake-sa-east-temp"

# -------------------------
# Step 1: Extract
# -------------------------

def extract(spark, log):
    log.logger.info("start step extract")
    print("Etapa EXTRACT iniciada...")
	# Exemplo: leitura de dados brutos de um bucket S3

    dt = datetime.now()

    data = dt.strftime('%d-%m-%Y')

    for i in range(23, int(dt.strftime('%y')) + 1):
        anoShort = str(i).zfill(2)
        ano = "20" + anoShort

        if anoShort == "20":
            write_mode = "overwrite"
            aplicar = tratamento_completo
        else:
            write_mode = "append"
            aplicar = tratamento_simples

        if ano != "2025":
            # ---- Processa CSV até 2024 ----
            arquivo = f"{bucket_csv}/{ano}/{anoShort}-{data}.csv"
            print(arquivo)
            try:
                df = spark.read.option("sep", ";").option("header", True).csv(arquivo)

                aplicar(df).write.mode(write_mode).parquet(tm_1)
                print(f"Processado {ano} (CSV) com write_mode={write_mode}")

            except Exception as e:
                print(f"Nenhum arquivo CSV encontrado para {ano}: {e}")
                continue

        else:
            # ---- Processa Parquet em 2025 ----
            base_path = f"{bucket_parquet}/2025"
            arquivo = get_weekly_partition(spark, base_path)

            if not arquivo:
                print("Nenhum parquet encontrado em 2025 (semana atual ou anterior).")
                continue

            print(f"Lendo parquet em: {arquivo}")

            try:
                df = spark.read.parquet(arquivo)
                aplicar(df).write.mode(write_mode).parquet(tm_1)
                print(f"Processado 2025 (Parquet) com write_mode={write_mode}")
            except Exception as e:
                print(f"Erro ao processar parquet de 2025: {e}")
                continue

    dfFinal = spark.read.parquet(tm_1)

    # dfFinal.createOrReplaceTempView("tm_srag")

	# -------------------------
	# importação de patient_id para melhoria do dado
	# -------------------------
    df_patient = spark.table('datalake_table').select('euid', 'cpf', '@timestamp')

    df_patient = df_patient.withColumn(
		"cpf",
		F.lpad(F.col("cpf").cast("string"), 11, "0")
	)

    df_patient = (
		df_patient
		.join(dfFinal.select("CAMPO_CPF").distinct(), dfFinal['CAMPO_CPF'] == df_patient.cpf, "semi")
	)

    df_patient.write.mode('overwrite').parquet(tm_2)

    print("Extração concluída.")


# -------------------------
# Step 2: Transform
# -------------------------

def transform(spark, log):
    print("Etapa TRANSFORM iniciada...")
    log.logger.info("start step transform")
    print("leitura do df_Final")
    df_Final = spark.read.parquet(tm_1)

    df_Final.createOrReplaceTempView("tm_1")

    print("leitura do df_patient")
    df_patient = spark.read.parquet(tm_2)

    window = Window.partitionBy("cpf").orderBy(F.col("@timestamp").desc())
    print("Filtro de paciente mais recente")
    df_patient = (
		df_patient
		.withColumn("rn", F.row_number().over(window))  
		.filter("rn = 1")  # mantém apenas os mais recentes
		.drop("rn")
	)

    df_patient.createOrReplaceTempView('tm_2')
    print("Join dos dataframes")
    df_sql = spark.sql("""
                select 
                    SHA2(LPAD(c.euid, 14, '0'), 256) id_paciente,
                    CASE WHEN COALESCE(TRIM(`#CAMPO21`),'N') = 'N' THEN 'N' ELSE 'S' END as st_21,
                    campo1,
                    campo2,
                    campo3,
                    campo4,
                    campo5,
                    campo6,
                    CASE WHEN COALESCE(TRIM(campo7),'N') = 'N' THEN 'N' ELSE 'S' END as st_7,
                    campo8,
                    campo9,
                    campo10,
                    campo11,
                    CASE WHEN COALESCE(TRIM(campo12),'N') = 'N' THEN 'N' ELSE 'S' END as st_12,
                    campo13,
                    campo14,
                    campo15,
                    campo16,
                    campo17,
                from tm_1 s
                inner join tm_2 c
                    on s.CAMPO_CPF = c.cpf
                """)
    print("Gravação do resultado da transformação")
    df_sql.write.mode('overwrite').parquet(sql_join_)

    print("Transformação concluída.")


# -------------------------
# Step 3: Load
# -------------------------

def load(log, env, spark, spark_session):
    print("Etapa LOAD iniciada...")
    # Exemplo: gravação no destino final
    log.logger.info("start step load")

    df_sql = spark.read.parquet(sql_join_)

    schema = env.source[0].schema
    table = env.source[0].table
    # -------------------------
    # Autenticação
    # -------------------------
    host_int = env.source[0].dbHost
    db_int = env.source[0].dbDatabase
    db_port = env.source[0].db_port
    user = env.secrets[env.params.secrets[0]].username
    pwd = pwdDecode(env.secrets[env.params.secrets[0]].password)

    my_redshift_url = f"jdbc:redshift://{host_int}:{db_port}/{db_int}?user={user}&password={pwd}"

    df_sql.write \
        .format("io.github.spark_redshift_community.spark.redshift") \
        .option("url", my_redshift_url) \
        .option("dbtable", f"{schema}.{table}") \
        .option("preactions",f"truncate table {schema}.{table}") \
        .option("tempdir", LocalTempNoS3) \
        .option("extracopyoptions","maxerror 100000") \
        .option("forward_spark_s3_credentials", True) \
        .mode("append").save()

    log.logger.info("Finished process")
    spark_session.delete_session()

    print("Carga concluída.")


def main(args):
    
    app_name = "pipeline"

    log = DatalakeLogger(name = app_name, service = "emr")

    log.logger.info("Start spark")
    spark_session = SparkSessionHandler(app_name = app_name, logger = log.logger)
    spark = spark_session.create_session()

    # Cria cópias independentes da lista de argumentos
    args_import = list(args)
    args_airflow = list(args)

    args_parsed, unknown = parse_args(args_import) #parsed_args(args) importado de inputs.py

    log.logger.info("Reading inputs")
    inputs_handler = InputsHandler(
        inputs_path = args_parsed.inputs_path.strip(),
        datalake_name = args_parsed.datalake_name, 
        logger = log.logger
    )

    inputs_handler.get_secrets()

    env = Box(inputs_handler.inputs)
    
    parsed, _ = parsed_args(unknown or args_airflow) #parsed_args(args) importado deste arquivo
    
    print(f"Iniciando etapa: {parsed.step.upper()}")

    try:
        if parsed.step == "extract":
            extract(spark, log)
        elif parsed.step == "transform":
            transform(spark, log)
        elif parsed.step == "load":
            load(log, env, spark, spark_session)
        print(f"Etapa {parsed.step.upper()} concluída com sucesso.")
    except Exception as e:
        print(f"Erro na etapa {parsed.step.upper()}: {e}")
        raise


if __name__ == "__main__":
    main(sys.argv[1:])
