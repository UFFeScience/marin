from helpers.irace_metadata import save_irace_metadata
from helpers.pipeline_job import run_pipeline_job
from datetime import datetime, timedelta
from helpers.parser import build_parser
from SparkApps import SparkApps
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import sys
import time
import traceback


def safe_sleep(seconds: float):
    """Evita race conditions entre morte da JVM e novo SparkSubmit."""
    try:
        time.sleep(seconds)
    except Exception:
        pass


# ---------------------------------------------------------------
# PARSING DOS ARGUMENTOS
# ---------------------------------------------------------------
bash_parameters = sys.argv
args = build_parser().parse_args()

date_ref = (datetime.now() - timedelta(hours=3)).date().strftime("%Y-%m-%d")

print(datetime.now(), 'Starting process')

configuration_id = args.configId
instance_id = args.instanceId
seed = args.seed
instance = args.instance
irace_boundMax = args.boundMax

#file_path = f'{Path.cwd()}/files/{instance}'
file_path = f'/shared/files/{instance}'
if not Path(file_path).exists():
    raise FileNotFoundError(
        f"O diretório de instâncias não existe: {file_path}. "
        f"Você esqueceu de passar --instance?"
    )

# ---------------------------------------------------------------
# CONSTRUÇÃO DO DICIONÁRIO DE PARÂMETROS DO SPARK
# ---------------------------------------------------------------
parameters = {}

for key, value in vars(args).items():
    if value is not None:
        if key == 'executorMemory':
            parameters[key] = str(value) + 'G'
        elif key == 'maxSizeInFlight' or key == 'shuffleIndexCacheSize':
            parameters[key] = str(value) + 'm'                
        elif key == 'shuffleUnsafeBuffer' or key == 'shuffleFileBuffer':
            parameters[key] = str(value) + 'k'                
        else:
            parameters[key] = value

spark_obj = None
begin = None
end = None
execution = False
#total = 100000000  # valor arbitrário para falhas
# se não for o boundMax e o spark falhar, o irace para se o total devolvido for 100000000
# falhas devem ser acompanhadas pelo log, verificar se aparece stack trace.
total = irace_boundMax 

# ---------------------------------------------------------------
# EXECUÇÃO DO SPARK
# ---------------------------------------------------------------
try:
    spark_obj = SparkApps(parameters)
    print("Spark master:", spark_obj.sc.master)
    print("Deploy mode:", spark_obj.sc.getConf().get(
        "spark.submit.deployMode", "não definido"
    ))
    print("Application ID:", spark_obj.sc.applicationId)
    print("Spark version:", spark_obj.spark.version)
    
    begin = time.time()
    #end_actual = spark_obj.logs_word_count(path=file_path)    
    job_result = run_pipeline_job(spark_obj, file_path, irace_boundMax)
    #end = time.time()
    #total = end - begin
    total = job_result["value"]
    execution = True

except Exception as error:
    end = datetime.now()
    execution = False
    print(error)
    traceback.print_exc()
    #total = 100000000  # mantém valor alto como no original

finally:
    if spark_obj is not None:
        try:
            spark_obj.spark_stop()
        except Exception:
            pass

    # evita morte simultânea da JVM e próximo SparkSubmit
    safe_sleep(1.0)
    if total >= irace_boundMax:
        total = irace_boundMax


# ---------------------------------------------------------------
# SALVAR METADADOS DO IRACE (APENAS QUANDO IRACE estiver rodando)
# ---------------------------------------------------------------
if instance_id is not None:
    irace_metadata = {
        'instance': instance,
        'instance_id': instance_id,
        'configuration_id': configuration_id,
        'parameters': parameters,
        'begin': begin,
        'end': end,
        'total': total,
        'execution_status': execution
    }

    path = f"{Path.cwd()}/logs"
    save_irace_metadata(date_ref, path, irace_metadata)


# ---------------------------------------------------------------
# ⚠️ A ÚLTIMA SAÍDA — USADA PELO IRACE ⚠️
# NÃO PRINTAR MAIS NADA DEPOIS DISSO.
# ---------------------------------------------------------------
print(total)
