#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import math
import subprocess
import os
import sys
import time
import random
import re
from datetime import datetime

# ============================================================
# Funções auxiliares
# ============================================================

def pick_params(k, params):
    """Seleciona k parâmetros aleatórios do conjunto 'params'."""    
    picks = random.sample(params, k)
    #picks = params[slice(k)] # passou a valor a ordem que os parâmetros estão no arquivo csv.
    # params passa a ter somente os elementos que  não estão em picks
    params = [p for p in params if p not in picks]
    return picks, params

def swap_params(s, i, p_remaining_params):
    # usamos pick_params para buscar novos elementos, que substituirão elementos em s.
    new_params, remaining_params = pick_params(i, p_remaining_params)
    
    # itens que saem de s (e voltarão pro pool de params)
    # total random
    #out_params = random.sample(s, i)
    # sai quem está no inicio da lista, menos random
    out_params = s[:i]
    
    # s passa a ter somente os elemento que nao foram escolhidos para swap
    s = [p for p in s if p not in out_params]
    
    # os elementos que saíram de s voltam para o pool.
    remaining_params.extend(out_params)    

    # s passa a ter os i novos + o resto antigo
    s = s + new_params
    return s, remaining_params


def get_irace_path():
    import rpy2.robjects as ro

    # Carregar o pacote "irace"
    ro.r('library("irace")')

    # Executar o comando system.file(package="irace")
    install_path = ro.r('system.file(package = "irace")')[0]
    return install_path + "/bin/irace"

def update_boundmax_scenario(best_time):
    """
    Atualiza o valor de 'boundMax' no arquivo scenario.txt.

    """
    filename = "scenario.txt"

    with open(filename, "r", encoding="utf-8") as f:
        lines = f.readlines()

    found = False
    for i, line in enumerate(lines):
        if line.startswith("boundMax = "):
            lines[i] = f"boundMax =  {str(math.ceil(best_time))}\n"
            found = True
            break

    if not found:
        raise ValueError("Linha 'boundMax = ' não encontrada no arquivo.")

    with open(filename, "w", encoding="utf-8") as f:
        f.writelines(lines)

def update_effort_limit(best_time):
    """
    Atualiza o valor de 'effort-limit' no arquivo parameters-capopt.txt.

    """
    filename = "parameters-capopt.txt"

    with open(filename, "r", encoding="utf-8") as f:
        lines = f.readlines()

    found = False
    for i, line in enumerate(lines):
        if line.startswith("effort-limit:"):
            lines[i] = f"effort-limit: {best_time}\n"
            found = True
            break

    if not found:
        raise ValueError("Linha 'effort-limit:' não encontrada no arquivo.")

    with open(filename, "w", encoding="utf-8") as f:
        f.writelines(lines)

# ==============================================================================
# Chamada para uma execução do irace. Análogo à digitar no terminal:
# /home/italo/R/x86_64-pc-linux-gnu-library/4.1/irace/bin/irace >> irace.log &
# ==============================================================================

def run_irace(s, k, i, best_time, time_budget_tier_1, time_budget_tier_2, time_budget_tier_3, budget_adaptive_factor):
    """
    Executa o pacote iRace via terminal Linux com os parâmetros da solução s.
    Bloqueia o processo pai até o término.
    """   
    #update_boundmax_scenario(best_time)
    print(f"\n>>> boundMax atualizado no arquivo scenario.txt ...")
    print(f"\n>>> Executando iRace para k = {k}, i = {i}, budget_adaptive_factor = {budget_adaptive_factor}, boundMax = {math.ceil(best_time)}")
    print(f"\n>>>time_budget_tier_1 = {math.ceil(time_budget_tier_1)}, time_budget_tier_2 = {math.ceil(time_budget_tier_2)}, time_budget_tier_3 = {math.ceil(time_budget_tier_3)} ")

    # Caminho completo do executável iRace
    
    #irace_call = "/home/italo/R/x86_64-pc-linux-gnu-library/4.1/irace/bin/irace"
    irace_call = "/usr/local/lib/R/site-library/irace/bin/irace"
                  
    finished_testing = False
    
    if k in [4, 5, 6, 7]:
        budget = math.ceil(time_budget_tier_1)
    elif k in [8, 9, 10, 11, 12, 13, 14, 15]:
        budget = math.ceil(time_budget_tier_2)
    elif k in [16, 17]:
        budget = math.ceil(time_budget_tier_3)
    
    try:
        # Redireciona a saída padrão e de erro para o arquivo de log
        with open("irace.log", "a") as logfile:
            result = subprocess.run(
                [irace_call, "--max-time", str(budget), "--bound-max", str(math.ceil(best_time))],
                stdout=logfile,
                stderr=subprocess.STDOUT,
                text=True
            )
        finished_testing = check_finished_testing("irace.log")
        if not finished_testing:
            print("Ajustando budget do irace...")
            budget = parse_budget_from_irace_log("irace.log")
            if isinstance(budget, int):                
                with open("irace.log", "a") as logfile:
                    result = subprocess.run(
                        #[irace_call, "--max-experiments", str(budget), "--bound-max", str(math.ceil(best_time))],
                        [irace_call, "--max-time", str(budget), "--bound-max", str(math.ceil(best_time))],
                        stdout=logfile,
                        stderr=subprocess.STDOUT,
                        text=True
                    )
            else:
                raise ValueError("Não foi possível encontrar o budget mínimo no log do irace.")
        
    except Exception as e:
        finished_testing = True
        print(f"⚠️ Ocorreu um erro(run_irace): {e}")        
    print("iRace terminou (execução bloqueante).")
    
    # Extrair o tempo de pipeline, e o valor fitness de cada parâmetro do log do irace
    result = parse_irace_result("irace.log")
    rename_irace_log(k, i)
    return result

# ==============================================================================
# Obtém o budget do log de uma execução do irace que falhou. 
# ==============================================================================
def parse_budget_from_irace_log(irace_log_file):
    with open(irace_log_file, "r", encoding="utf-8") as f:
        linhas = f.readlines()

    offset = 1
    found = False
    budget = 0
    while not found and offset < 10:        
        if "irace == Insufficient budget" in linhas[len(linhas) - offset]:
            found = True
            match = re.search(r"'(\d+)'", linhas[len(linhas) - offset])
            budget = int(match.group(1))
            print(f"budget ajustado para: {budget}")
        else:
            offset += 1
    if not found:
        raise ValueError("parse_budget_from_irace_log: Não foi encontrada uma execução finalizada no log do irace.")
    return budget
    
# ==============================================================================
# Checa se uma execução do irace finalizou normalmente.
# ==============================================================================
def check_finished_testing(irace_log_file):
    with open(irace_log_file, "r", encoding="utf-8") as f:
        linhas = f.readlines()

    offset = 1
    found = False
    while not found and offset < 10:        
        if "Finished testing" in linhas[len(linhas) - offset]:
            found = True
        else:
            offset += 1    
    return found

# ==============================================================================
# Renomear o log do irace para execuções em sequência ficarem em logs separados. 
# ==============================================================================
def rename_irace_log(k, i):
    random_num = random.randint(0, 999999) 
    novo_nome = f"irace_k_{k}_i_{i}_{random_num}.log"
    novo_nome_Rdata = f"irace_k_{k}_i_{i}_{random_num}.Rdata"
    comando = ["mv", "irace.log", novo_nome]
    comando_Rdata = ["mv", "irace.Rdata", novo_nome_Rdata]

    try:
        subprocess.run(comando, check=True)
        subprocess.run(comando_Rdata, check=True)
        print(f"✅ Arquivos renomeados para {novo_nome} e {novo_nome_Rdata}")
    except subprocess.CalledProcessError as e:
        print(f"❌ Erro ao renomear o arquivo: {e}")

# ============================================================
# Obtém do arquivo de log do irace o melhor tempo de pipeline
# e os parâmetros com valores otimizados 
# ============================================================

def parse_irace_result(caminho_arquivo):
    with open(caminho_arquivo, "r", encoding="utf-8") as f:
        linhas = f.readlines()

    # --- menor valor da 3ª coluna nas 10 linhas anteriores à penúltima ---
    if len(linhas) < 12:
        raise ValueError("O arquivo não possui linhas suficientes (mínimo 12).")

    offset = 1
    found = False
    while not found and offset < 10:        
        if "Finished testing" in linhas[len(linhas) - offset]:
            found = True
        else:
            offset += 1
    if not found:
        raise ValueError("Não foi encontrada uma execução finalizada no log do irace.")
    
    inicio = len(linhas) - (11 + offset)  # penúltima - 10
    fim = len(linhas) - offset      # penúltima (exclusivo)
    valores_numericos = []
    for linha in linhas[inicio:fim]:
        partes = linha.split()
        if len(partes) >= 3:
            try:
                valores_numericos.append(float(partes[2]))
            except ValueError:
                pass
    if not valores_numericos:
        raise ValueError("Não foram encontrados valores numéricos na terceira coluna.")
    menor_valor = min(valores_numericos)

    # --- localizar header com nomes dos parâmetros ---
    idx_header = None
    for i in range(len(linhas) - 1, -1, -1):
        s = linhas[i].strip()
        if ".ID." in s and "spark." in s:
            idx_header = i
            break
    if idx_header is None or idx_header + 1 >= len(linhas):
        raise ValueError("Não foi possível localizar o header de parâmetros ou a linha de valores.")

    header_tokens = linhas[idx_header].split()
    value_tokens = linhas[idx_header + 1].split()

    # ignorar a primeira coluna (ID)
    if len(value_tokens) <= 1:
        raise ValueError("Linha de valores da configuração elite está incompleta.")
    valores = value_tokens[1:]

    # lista de pares (nome, valor), ignorando colunas especiais
    ignore_cols = {".ID.", ".PARENT."}
    parametros = []
    for col_idx, col_name in enumerate(header_tokens):
        if col_name in ignore_cols:
            continue
        parametros.append([col_name, valores[col_idx]])

    return {"pipeline_time": menor_valor, "parameters": parametros}

# ============================================================
# Obtém o pool de parametros inicial
# ============================================================

def get_parameters_pool():
    # Reading comma-separated values into a list of lists
    data_matrix = []
    try:
        with open("marin_parameters_pool.csv", 'r') as file:
            for line in file:
                data_matrix.append(line.strip().split(';')) # Splits by semicolon
        del data_matrix[0]
    except Exception as e:
        print(f"⚠️ Ocorreu um erro(get_parameters_pool): {e}")
    return data_matrix

# ==================================================================================
# Gera os arquivos configurations.txt e parameters_spark.txt para execução do irace.
# ==================================================================================

def generate_irace_config(solution, all_params, arquivo_saida_1, arquivo_saida_2):    
    try:
        # Definir subdiretório
        subdir = "irace_configuration"
        os.makedirs(subdir, exist_ok=True)  # Cria o diretório se não existir

        # Construir os caminhos completos dentro do subdiretório
        arquivo_saida_1 = os.path.join(subdir, os.path.basename(arquivo_saida_1))
        arquivo_saida_2 = os.path.join(subdir, os.path.basename(arquivo_saida_2))
        
        # Buscamos os metadados dos parametros na lista geral.
        data_matrix = []
        for i in range(len(solution)):
            for j in range(len(all_params)):
                if(all_params[j][0] == solution[i][0]):
                    data_matrix.append(all_params[j])
        print("all_params => ", all_params)
        print("solution => ", solution)
        print("data_matrix => ", data_matrix)
        # Generate configurations_spark.txt file.
        with open(arquivo_saida_1, 'w', encoding='utf-8') as configurations_spark:
            for i in range(0, len(data_matrix)): #skip first line(header)
                print(data_matrix[i][0] + " ", file=configurations_spark, end='')
            configurations_spark.write("\n")
            for i in range(0, len(data_matrix)): #skip first line(header)
                print(data_matrix[i][2] + " ", file=configurations_spark, end='')
        print(f"✅ Arquivo '{arquivo_saida_1}' criado com sucesso!")
        
        # Generate parameters_spark.txt file.
        with open(arquivo_saida_2, 'w', encoding='utf-8') as parameters_spark:
            for i in range(0, len(data_matrix)): #skip first line(header)
                print(data_matrix[i][0] + "     ", file=parameters_spark, end='')
                print(data_matrix[i][1] + "     ", file=parameters_spark, end='')
                #print(data_matrix[i][2] + "     ", file=parameters_spark, end='')
                print(data_matrix[i][3] + " ", file=parameters_spark, end='')
                print(data_matrix[i][4] + "     ", file=parameters_spark, end='')
                parameters_spark.write("\n")
        print(f"✅ Arquivo '{arquivo_saida_2}' criado com sucesso!")

    except Exception as e:
        print(f"⚠️ Ocorreu um erro(generate_irace_config): {e}")
    return

# ========================================================================================================
# Fixup: parâmetros de s0 devem sair de params. Parâmetros de s que não estão em s0 devem voltar para params
# s = s0.copy()
# params = [p for p in params if p not in s0]
# s0 = [['a', '1'], ['b'], ['c']]
# s  = [['a'], ['d'], ['e']]
# params = ['f', 'g']
# quem esta em s e nao está em s0 tem que voltar para params.
# back_to_params = [p for p in s if p not in s0]
# params.extend(back_to_params)
# params = ['d', 'e', 'f', 'g']
# ========================================================================================================
def fixup_params(s0_param, s_param, params):
    print("params(ANTES) => ", params)
    print("s0_param => ", s0_param)
    print("s_param => ", s_param)
    
    # parametros de s0 saem de params. só fica em params quem nao está na solução s0
    params = [p for p in params if p[0] not in {x[0] for x in s0_param}]
                
    # quem esta em s e nao está em s0 tem que voltar para params.
    get_back_to_params = [p for p in s_param if p[0] not in {x[0] for x in s0_param}]
    params.extend(get_back_to_params)
    
    print("params(DEPOIS) => ", params)
    return params

# =================================================================================================
# Função para comparar se duas soluções são iguais, independente da ordem dos parâmetros na lista.
# =================================================================================================
def e_igual(lista_a, lista_b):    
    lista_a = sorted(lista_a)
    lista_b = sorted(lista_b)
    if len(lista_a) != len(lista_b):
        return False
    for i in range(len(lista_b)):
        if lista_a[i][0] != lista_b[i][0]:
            return False
    return True

# =================================================================================================
# Função que testa se uma determinada solução já passou por tuning.
# =================================================================================================
def solucao_ja_testada(all, s):
    for i in range(len(all)):
        if e_igual(all[i]['solution'],s):
            return True
    return False

def get_tuning_result(all, s):
    solution = []
    for i in range(len(all)):
        if e_igual(all[i]['solution'],s):
            solution = all[i]['solution']
    return solution

# ============================================================
# Algoritmo principal: Marin com Variable Neighborhood Descent
# ============================================================

def marin_vnd(params, NUM_PARAMS, k_param):
    vnd_log = os.path.join("vnd_logs", os.path.basename("vnd_log.txt"))
    all_solutions = []
    vnd_solutions = []
    all_params = params.copy()
    s_star = []
    f_s_star = 22.0
    f_s_star_old = 22.0
    s0 = []
    f_s0 = 22.0
    k = k_param  # valor inicial arbitrário
    budget_adaptive_factor = 1.0  # fator de ajuste do budget do irace.
    time_budget_tier_1 = 1800  # 30 minutos
    time_budget_tier_2 = 2700  # 45 minutos
    time_budget_tier_3 = 3600  # 60 minutos
    
    # Outter Loop
    while k <= NUM_PARAMS and len(params) > 0:
        # número máximo de tentativas consecutivas para encontrar uma solução melhor em cada vizinhança. Evita execuções muito longas.
        max_tries = max(3,math.ceil(math.sqrt(k)))
        with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
            print(f"\nOuter loop. k == {k}", file=vnd_log_txt, end='')            
            print(f"\nparams antes de pick_params => {params}",file=vnd_log_txt, end='')
            print(f"\ns0 antes de pick_params => {s0}",file=vnd_log_txt, end='')
            
        # pick_params deve manter os paramtetros anteriores de s e adiocionar mais um.
        if len(s0) == 0:
            element, params = pick_params(k, params)  
        else: 
            element, params = pick_params(1, params)  
        
        with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
            print(f"\nelement => {element}", file=vnd_log_txt, end='')
            print(f"\nparams após pick_params => {params}", file=vnd_log_txt, end='')      
            
        #s0.append(element[0])
        print(element)
        s0 = s0 + element
        
        with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
            print(f"\ns0 após pick_params => {s0}",file=vnd_log_txt, end='')
        
        # gerar arquivos configurations_spark.txt e parameters_spark.txt
        generate_irace_config(s0, all_params, "configurations_spark.txt", "parameters_spark.txt")
        
        begin_tuning = time.time()
        budget_adaptive_factor = f_s_star/f_s_star_old if f_s_star != 0 else 1.0  # Reset adaptive budget factor for each outer loop iteration
        
        irace_result = run_irace(s0, k, 0, f_s_star, time_budget_tier_1, time_budget_tier_2, time_budget_tier_3, budget_adaptive_factor)
        
        end_tuning = time.time()
        tuning_time = end_tuning - begin_tuning
                
        f_s0 = irace_result["pipeline_time"]
        s0 = irace_result["parameters"]
        
        with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
            print(f"\ns0: '{s0}'", file=vnd_log_txt, end='')
            print(f"\nf_s0: '{f_s0}'", file=vnd_log_txt, end='')
            
        s = s0.copy()
        i = 0       
        if f_s0 < f_s_star:
            s_star = s0.copy()
            f_s_star_old = f_s_star
            f_s_star = f_s0
            # Update adaptive budget factor after finding a new global best.
            budget_adaptive_factor = f_s_star/f_s_star_old if f_s_star != 0 else 1.0  
            time_budget_tier_1 = time_budget_tier_1 * budget_adaptive_factor
            time_budget_tier_2 = time_budget_tier_2 * budget_adaptive_factor
            time_budget_tier_3 = time_budget_tier_3 * budget_adaptive_factor
            with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
                print("\n*********************************************************************", file=vnd_log_txt, end='')
                print(f"\n     Melhora GLOBAL - VND Improvement(Outer loop) k = {k} | i = {i} ", file=vnd_log_txt, end='')
                print("\n*********************************************************************", file=vnd_log_txt, end='')
            vnd_solutions.append({"solution": s_star.copy(), "pipeline_time": f_s_star, "tuning_time": tuning_time})
        #nao pode ser i <= len(params) pois i é incrementado logo no inicio e ultrapassa o tamanho de params
        # Inner Loop
        while i != k and i < max_tries and i < len(params):
            i += 1
            with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
                print(f"\n          Inner loop. i == {i}", file=vnd_log_txt, end='')
                print(f"\n          s antes de swap_params => {s}", file=vnd_log_txt, end='')
                print(f"\n          params antes de swap_params => {params}", file=vnd_log_txt, end='')
                
            s, params = swap_params(s, i, params)
            
            with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
                print("\n         swap_params executou.", file=vnd_log_txt, end='')
                print(f"\n          s: '{s}'", file=vnd_log_txt, end='')
                print(f"\n          params: '{params}'", file=vnd_log_txt, end='')
                
            generate_irace_config(s, all_params, "configurations_spark.txt", "parameters_spark.txt")
            begin_tuning = time.time()
            if(not solucao_ja_testada(all_solutions,s)):
                irace_result = run_irace(s, k, i, f_s_star, time_budget_tier_1, time_budget_tier_2, time_budget_tier_3, budget_adaptive_factor)
            else:
                irace_result = get_tuning_result(all, s)
            
            end_tuning = time.time()
            tuning_time = end_tuning - begin_tuning
            f_s = irace_result["pipeline_time"]
            s = irace_result["parameters"]
            
            with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
                print(f"\n          s: '{s}'", file=vnd_log_txt, end='')
                print(f"\n          f_s: '{f_s}'", file=vnd_log_txt, end='')

            if f_s < f_s0:
                with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
                    print("\n           *************", file=vnd_log_txt, end='')
                    print("\n            Melhora LOCAL ", file=vnd_log_txt, end='')
                    print("\n           *************", file=vnd_log_txt, end='')
                s0 = s.copy()
                f_s0 = f_s
                all_solutions.append({"solution": s.copy(), "pipeline_time": f_s, "tuning_time": tuning_time})
                i = 0 # Essa atribuição representa continuar trocando i parâmetros enquanto o tempo continuar melhorando.

                if f_s < f_s_star:
                    with open(vnd_log, 'a', encoding='utf-8') as vnd_log_txt:
                        print("\n           ************************************************************************", file=vnd_log_txt, end='')
                        print(f"\n                   Melhora GLOBAL - VND Improvement(Inner Loop) k = {k} | i = {i} ", file=vnd_log_txt, end='')
                        print("\n           ************************************************************************", file=vnd_log_txt, end='')
                    s_star = s.copy()
                    f_s_star_old = f_s_star
                    f_s_star = f_s
                    # Update adaptive budget factor after finding a new global best.
                    budget_adaptive_factor = f_s_star/f_s_star_old if f_s_star != 0 else 1.0  
                    time_budget_tier_1 = time_budget_tier_1 * budget_adaptive_factor
                    time_budget_tier_2 = time_budget_tier_2 * budget_adaptive_factor
                    time_budget_tier_3 = time_budget_tier_3 * budget_adaptive_factor
                    vnd_solutions.append({"solution": s_star.copy(), "pipeline_time": f_s_star, "tuning_time": tuning_time})
                    
            else:
                params = fixup_params(s0, s, params)
                s = s0.copy() # descarta o que foi obtido na solução s. reverte à s0
                
            # critério de parada
            # Se houve uma melhora global, partimos para uma vizinhança com mais parâmetros.
            if f_s_star == f_s:
                break

        k += 1        

    return s_star, f_s_star, all_solutions, vnd_solutions


# ============================================================
# Execução principal
# ============================================================

if __name__ == "__main__":
    begin = time.time()
    #bash_parameters = sys.argv
    #print("bash_parameters => ", bash_parameters)
    #exit(0)
    all_params = get_parameters_pool() # a função já retorna os parâmetros sem o header.
    NUM_PARAMS = len(all_params)
    #k = 1
    k = 10
    #irace_path = get_irace_path()
    best_solution, best_value, all_solutions, vnd_solutions = marin_vnd(all_params, NUM_PARAMS, k)
    end = time.time()
    vnd_time = end - begin

    os.makedirs("vnd_logs", exist_ok=True)  # Cria o diretório se não existir

    # Construir os caminhos completos dentro do subdiretório
    resultado_final = os.path.join("vnd_logs", os.path.basename("resultado_final.txt"))   

    with open(resultado_final, 'w', encoding='utf-8') as resultado_final_txt:
        print("\n==================== RESULTADO FINAL ====================",file=resultado_final_txt, end='')
        print(f"\nMelhor solução: {best_solution}",file=resultado_final_txt, end='')        
        print(f"\nValor de f(s*): {best_value}",file=resultado_final_txt, end='')        
        print(f"\nTempo de VND: {vnd_time}",file=resultado_final_txt, end='')        
        print(f"\nSoluções testadas pela VND: {all_solutions}", file=resultado_final_txt, end='')
        print(f"\nSoluções aceitas pela VND: {vnd_solutions}", file=resultado_final_txt, end='')    

    print("\n==================== RESULTADO FINAL ====================")
    print("Melhor solução:", best_solution)
    print("Valor de f(s*):", best_value)
    print("Tempo de VND:", vnd_time)
    print("Soluções testadas pela VND:", all_solutions)
    print("Soluções aceitas pela VND:", vnd_solutions)
    print("========================================================")
    
    #    
    # Mover os resultados do container para a pasta compartilhada com o host assim que a execução terminar
    # para evitar perde-los.
    #
    
    run_type = ""
    if NUM_PARAMS <= 3:
        run_type = "trial_run"
    else:
        run_type = "real_run"
    date_string = datetime.now().strftime("%Y_%m_%d")
    
    # 1) Mover os arquivos de log e Rdata do irace para a pasta vnd_logs
    try:
        subprocess.run(["mv irace_k_* vnd_logs"], shell=True, check=True)
        print("Logs do irace e Rdata movidos com sucesso para a pasta vnd_logs.")
    except subprocess.CalledProcessError as e:
        print(f"Error: {e}")

    # 2) Copiar a pasta logs para a pasta vnd_logs
    try:
        subprocess.run(["cp -r logs vnd_logs"], shell=True, check=True)
        print("Pasta logs copiada com sucesso para a pasta vnd_logs.")
    except subprocess.CalledProcessError as e:
        print(f"Error: {e}")
    
    # 3) Compactar a pasta vnd_logs em um arquivo zip na raíz do projeto.
    zip_filename = f"m4_{run_type}_{date_string}.zip"
    subprocess.run(["zip", "-r", zip_filename, "vnd_logs"], check=True)
    print(f"Pasta vnd_logs compactada com sucesso em {zip_filename}.")

    # 4) Mover o arquivo zip para a pasta compartilhada com o host.
    try:
        subprocess.run(["mv", zip_filename, "/shared/vnd_logs"], check=True)
        print("Arquivo zip movido com sucesso para a pasta compartilhada com o host.")
    except subprocess.CalledProcessError as e:
        print(f"Error: {e}")