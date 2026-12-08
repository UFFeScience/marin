#!/usr/bin/env Rscript
# Script de exemplo para testar a conexão com Spark usando R
# Execute este script dentro do container 'app-python-r'

cat("=============================================================\n")
cat("TESTANDO CONEXÃO COM SPARK USANDO R\n")
cat("=============================================================\n\n")

# Carregar bibliotecas necessárias
suppressMessages({
  library(sparklyr)
  library(dplyr)
})

tryCatch({
  # Configurar conexão com Spark
  cat("Conectando ao Spark Master...\n")
  
  config <- spark_config()
  config$spark.executor.memory <- "1G"
  config$spark.executor.cores <- 2
  
  sc <- spark_connect(
    master = "spark://spark-master:7077",
    config = config,
    app_name = "TestSparkR"
  )
  
  cat("✓ Conexão com Spark Master estabelecida com sucesso!\n")
  cat(paste("✓ Spark Version:", spark_version(sc), "\n"))
  
  # Criar um DataFrame de teste
  cat("\nCriando DataFrame de teste...\n")
  test_data <- data.frame(
    id = 1:5,
    name = c("Alice", "Bob", "Charlie", "David", "Eve"),
    value = c(100.5, 200.7, 300.9, 400.2, 500.4)
  )
  
  # Copiar para Spark
  spark_df <- copy_to(sc, test_data, "test_data", overwrite = TRUE)
  
  cat("✓ DataFrame copiado para Spark:\n")
  print(spark_df)
  
  # Realizar operação simples
  cat("\nRealizando operação de agregação...\n")
  result <- spark_df %>%
    summarise(
      count = n(),
      mean_value = mean(value),
      sum_value = sum(value)
    ) %>%
    collect()
  
  cat("✓ Resultado da agregação:\n")
  print(result)
  
  # Desconectar
  spark_disconnect(sc)
  cat("\n✓ Teste concluído com sucesso!\n")
  
}, error = function(e) {
  cat(paste("✗ Erro ao conectar com Spark:", e$message, "\n"))
})

cat("\n=============================================================\n")
