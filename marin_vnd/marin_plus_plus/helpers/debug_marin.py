from pyspark.sql import DataFrame

def smoke_compute(df: DataFrame):
    print("\n[SMOKE] Schema:")
    df.printSchema()

    # 1) Mostrar algumas linhas — seguro
    print("\n[SMOKE] Primeiras linhas (show):")
    df.show(5, truncate=False)

    # 2) Ação segura que materializa o DF inteiro
    try:
        c = df.count()
        print(f"\n[SMOKE] count() -> {c}")
    except Exception:
        print("\n[SMOKE][ERRO] df.count() falhou:")
        import traceback; traceback.print_exc()
        return

    # 3) Uma estatística segura
    try:
        print("\n[SMOKE] describe():")
        df.describe().show()
    except Exception:
        print("\n[SMOKE][WARN] describe() falhou (ok).")

    # 4) Sample seguro sem coletar tudo
    try:
        sample = df.limit(20).toPandas()
        print(f"\n[SMOKE] Sample pandas -> {len(sample)} linhas")
    except Exception:
        print("\n[SMOKE][WARN] toPandas() falhou.")
