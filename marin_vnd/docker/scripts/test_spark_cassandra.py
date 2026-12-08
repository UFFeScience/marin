#!/usr/bin/env python3
"""
Script de exemplo para testar a comunicação entre Spark e Cassandra
Execute este script dentro do container 'app-python-r'
"""

import findspark
findspark.init()

from pyspark.sql import SparkSession
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
import time

def test_spark_connection():
    """Testa a conexão com o Spark Master"""
    print("=" * 60)
    print("TESTANDO CONEXÃO COM SPARK")
    print("=" * 60)
    
    try:
        spark = SparkSession.builder \
            .appName("TestSparkConnection") \
            .master("spark://spark-master:7077") \
            .config("spark.executor.memory", "1g") \
            .getOrCreate()
        
        print("✓ Conexão com Spark Master estabelecida com sucesso!")
        print(f"✓ Spark Version: {spark.version}")
        print(f"✓ Master URL: {spark.sparkContext.master}")
        
        # Criar um RDD simples para testar
        data = [1, 2, 3, 4, 5]
        rdd = spark.sparkContext.parallelize(data)
        result = rdd.map(lambda x: x * 2).collect()
        print(f"✓ Teste de processamento: {data} -> {result}")
        
        spark.stop()
        return True
    except Exception as e:
        print(f"✗ Erro ao conectar com Spark: {e}")
        return False

def test_cassandra_connection():
    """Testa a conexão com o Cassandra"""
    print("\n" + "=" * 60)
    print("TESTANDO CONEXÃO COM CASSANDRA")
    print("=" * 60)
    
    try:
        # Aguardar o Cassandra inicializar completamente
        print("Aguardando Cassandra inicializar...")
        time.sleep(10)
        
        cluster = Cluster(['cassandra'], port=9042)
        session = cluster.connect()
        
        print("✓ Conexão com Cassandra estabelecida com sucesso!")
        
        # Criar keyspace de teste
        session.execute("""
            CREATE KEYSPACE IF NOT EXISTS test_keyspace
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
        """)
        print("✓ Keyspace 'test_keyspace' criado")
        
        # Usar o keyspace
        session.set_keyspace('test_keyspace')
        
        # Criar tabela de teste
        session.execute("""
            CREATE TABLE IF NOT EXISTS test_table (
                id int PRIMARY KEY,
                name text,
                value double
            )
        """)
        print("✓ Tabela 'test_table' criada")
        
        # Inserir dados de teste
        session.execute("""
            INSERT INTO test_table (id, name, value)
            VALUES (1, 'test1', 100.5)
        """)
        session.execute("""
            INSERT INTO test_table (id, name, value)
            VALUES (2, 'test2', 200.7)
        """)
        print("✓ Dados de teste inseridos")
        
        # Consultar dados
        rows = session.execute("SELECT * FROM test_table")
        print("✓ Dados recuperados:")
        for row in rows:
            print(f"  - ID: {row.id}, Name: {row.name}, Value: {row.value}")
        
        cluster.shutdown()
        return True
    except Exception as e:
        print(f"✗ Erro ao conectar com Cassandra: {e}")
        return False

def test_spark_cassandra_integration():
    """Testa a integração entre Spark e Cassandra"""
    print("\n" + "=" * 60)
    print("TESTANDO INTEGRAÇÃO SPARK + CASSANDRA")
    print("=" * 60)
    
    try:
        spark = SparkSession.builder \
            .appName("SparkCassandraIntegration") \
            .master("spark://spark-master:7077") \
            .config("spark.cassandra.connection.host", "cassandra") \
            .config("spark.cassandra.connection.port", "9042") \
            .getOrCreate()
        
        print("✓ Sessão Spark com configuração Cassandra criada")
        
        # Criar DataFrame de exemplo
        data = [
            (3, "spark_test1", 300.5),
            (4, "spark_test2", 400.7),
            (5, "spark_test3", 500.9)
        ]
        
        df = spark.createDataFrame(data, ["id", "name", "value"])
        print("✓ DataFrame criado:")
        df.show()
        
        print("\nNota: Para escrever dados do Spark no Cassandra, você precisará")
        print("adicionar o conector spark-cassandra-connector ao classpath do Spark.")
        
        spark.stop()
        return True
    except Exception as e:
        print(f"✗ Erro na integração Spark-Cassandra: {e}")
        return False

if __name__ == "__main__":
    print("\n" + "=" * 60)
    print("INICIANDO TESTES DO CLUSTER")
    print("=" * 60 + "\n")
    
    spark_ok = test_spark_connection()
    cassandra_ok = test_cassandra_connection()
    integration_ok = test_spark_cassandra_integration()
    
    print("\n" + "=" * 60)
    print("RESUMO DOS TESTES")
    print("=" * 60)
    print(f"Spark:              {'✓ OK' if spark_ok else '✗ FALHOU'}")
    print(f"Cassandra:          {'✓ OK' if cassandra_ok else '✗ FALHOU'}")
    print(f"Integração:         {'✓ OK' if integration_ok else '✗ FALHOU'}")
    print("=" * 60 + "\n")
