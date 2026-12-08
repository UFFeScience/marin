#!/usr/bin/env python3
"""
Exemplo de aplicação que envia tarefas para o Spark e armazena resultados no Cassandra
Execute este script dentro do container 'app-python-r'
"""

import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, sum as spark_sum, count
from cassandra.cluster import Cluster
import time

def create_spark_session():
    """Cria uma sessão Spark"""
    spark = SparkSession.builder \
        .appName("SparkCassandraApp") \
        .master("spark://spark-master:7077") \
        .config("spark.executor.memory", "1g") \
        .config("spark.executor.cores", "2") \
        .getOrCreate()
    return spark

def create_cassandra_session():
    """Cria uma sessão Cassandra"""
    cluster = Cluster(['cassandra'], port=9042)
    session = cluster.connect()
    
    # Criar keyspace se não existir
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS analytics
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
    """)
    
    session.set_keyspace('analytics')
    
    # Criar tabela de resultados
    session.execute("""
        CREATE TABLE IF NOT EXISTS sales_summary (
            region text PRIMARY KEY,
            total_sales double,
            avg_price double,
            transaction_count bigint
        )
    """)
    
    return session, cluster

def process_data_with_spark(spark):
    """Processa dados usando Spark"""
    print("\n" + "=" * 60)
    print("PROCESSANDO DADOS COM SPARK")
    print("=" * 60)
    
    # Criar dados de exemplo (simulando vendas)
    sales_data = [
        ("Norte", "Produto A", 100.0, 10),
        ("Norte", "Produto B", 150.0, 5),
        ("Sul", "Produto A", 120.0, 8),
        ("Sul", "Produto C", 200.0, 3),
        ("Leste", "Produto B", 180.0, 7),
        ("Leste", "Produto A", 110.0, 12),
        ("Oeste", "Produto C", 220.0, 4),
        ("Oeste", "Produto A", 95.0, 15),
    ]
    
    # Criar DataFrame
    df = spark.createDataFrame(
        sales_data,
        ["region", "product", "price", "quantity"]
    )
    
    print("\n✓ Dados de entrada:")
    df.show()
    
    # Calcular vendas totais
    df = df.withColumn("total", col("price") * col("quantity"))
    
    # Agregar por região
    summary = df.groupBy("region").agg(
        spark_sum("total").alias("total_sales"),
        avg("price").alias("avg_price"),
        count("*").alias("transaction_count")
    )
    
    print("\n✓ Resultado da agregação:")
    summary.show()
    
    # Converter para lista de dicionários
    results = summary.collect()
    results_dict = [row.asDict() for row in results]
    
    return results_dict

def save_to_cassandra(session, results):
    """Salva resultados no Cassandra"""
    print("\n" + "=" * 60)
    print("SALVANDO RESULTADOS NO CASSANDRA")
    print("=" * 60)
    
    for result in results:
        session.execute("""
            INSERT INTO sales_summary (region, total_sales, avg_price, transaction_count)
            VALUES (%s, %s, %s, %s)
        """, (
            result['region'],
            result['total_sales'],
            result['avg_price'],
            result['transaction_count']
        ))
        print(f"✓ Salvo: {result['region']} - Total: R$ {result['total_sales']:.2f}")
    
    print("\n✓ Todos os resultados salvos com sucesso!")

def query_cassandra_results(session):
    """Consulta os resultados salvos no Cassandra"""
    print("\n" + "=" * 60)
    print("CONSULTANDO RESULTADOS DO CASSANDRA")
    print("=" * 60)
    
    rows = session.execute("SELECT * FROM sales_summary")
    
    print("\nResumo de Vendas por Região:")
    print("-" * 60)
    for row in rows:
        print(f"Região: {row.region:10s} | "
              f"Total: R$ {row.total_sales:10.2f} | "
              f"Preço Médio: R$ {row.avg_price:6.2f} | "
              f"Transações: {row.transaction_count}")
    print("-" * 60)

def main():
    """Função principal"""
    print("\n" + "=" * 60)
    print("APLICAÇÃO SPARK + CASSANDRA")
    print("=" * 60)
    
    try:
        # Aguardar serviços inicializarem
        print("\nAguardando serviços inicializarem...")
        time.sleep(5)
        
        # Criar sessões
        print("\nCriando sessão Spark...")
        spark = create_spark_session()
        print("✓ Sessão Spark criada")
        
        print("\nCriando sessão Cassandra...")
        cassandra_session, cassandra_cluster = create_cassandra_session()
        print("✓ Sessão Cassandra criada")
        
        # Processar dados com Spark
        results = process_data_with_spark(spark)
        
        # Salvar resultados no Cassandra
        save_to_cassandra(cassandra_session, results)
        
        # Consultar resultados
        query_cassandra_results(cassandra_session)
        
        # Limpar recursos
        print("\n✓ Aplicação executada com sucesso!")
        spark.stop()
        cassandra_cluster.shutdown()
        
    except Exception as e:
        print(f"\n✗ Erro na aplicação: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
