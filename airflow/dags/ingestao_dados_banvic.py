from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

import os
import csv
import shutil


def carregar_csv_no_datalake(**context):
    ds = context["ds"]
    diretorio_destino = os.path.join("/opt/airflow/datalake", ds, "csv")
    arquivo_destino = os.path.join(diretorio_destino, "transacoes.csv")
    os.makedirs(os.path.dirname(arquivo_destino), exist_ok=True)
    arquivo_origem = os.path.join("/opt/airflow/dags/data_sources", "transacoes.csv")
    shutil.copyfile(arquivo_origem, arquivo_destino)



def carregar_tabela_sql_no_datalake(tabela: str, data_execucao: str):

    diretorio_destino = os.path.join("/opt/airflow/datalake", data_execucao, "sql")
    os.makedirs(diretorio_destino, exist_ok=True)
    arquivo_destino = os.path.join(diretorio_destino, f"{tabela}.csv")

    hook = PostgresHook(postgres_conn_id="postgres_banvic")
    conn = hook.get_conn()
    cur = conn.cursor()
    
    cur.execute(f'SELECT * FROM "{tabela}"')
    colnames = [desc[0] for desc in cur.description]
    rows = cur.fetchall()

    with open(arquivo_destino, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(colnames)
        writer.writerows(rows)
    cur.close()
    conn.close()


tabelas_sql = ["agencias", "clientes", "colaborador_agencia", "colaboradores", "contas", "propostas_credito"]

def carregar_todas_as_tabelas_sql_no_datalake(**context):
    ds = context["ds"]
    for t in tabelas_sql:
        carregar_tabela_sql_no_datalake(t, ds)


def carregar_dados_no_data_warehouse(**context):
    ds = context["ds"]
    base_path = os.path.join("/opt/airflow/datalake", ds)

    db_dw = PostgresHook(postgres_conn_id="postgres_dw")
    conn = db_dw.get_conn()
    cur = conn.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS public.agencias (
        cod_agencia integer NOT NULL,
        nome character varying(255) NOT NULL,
        endereco text,
        cidade character varying(255),
        uf character(2),
        data_abertura date,
        tipo_agencia character varying(50)
        );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS public.clientes (
        cod_cliente integer NOT NULL,
        primeiro_nome character varying(255) NOT NULL,
        ultimo_nome character varying(255) NOT NULL,
        email character varying(255) NOT NULL,
        tipo_cliente character varying(50),
        data_inclusao timestamp with time zone,
        cpfcnpj character varying(18) NOT NULL,
        data_nascimento date,
        endereco text,
        cep character varying(9)

        );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS public.colaborador_agencia (
        cod_colaborador integer NOT NULL,
        cod_agencia integer NOT NULL
        );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS public.colaboradores (
        cod_colaborador integer NOT NULL,
        primeiro_nome character varying(255) NOT NULL,
        ultimo_nome character varying(255) NOT NULL,
        email character varying(255) NOT NULL,
        cpf character varying(14) NOT NULL,
        data_nascimento date,
        endereco text,
        cep character varying(9)
        );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS public.contas (
        num_conta bigint NOT NULL,
        cod_cliente integer,
        cod_agencia integer,
        cod_colaborador integer,
        tipo_conta character varying(50),
        data_abertura timestamp with time zone,
        saldo_total numeric(15,2),
        saldo_disponivel numeric(15,2),
        data_ultimo_lancamento character varying(50)
        );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS public.propostas_credito (
        cod_proposta integer NOT NULL,
        cod_cliente integer,
        cod_colaborador integer,
        data_entrada_proposta timestamp with time zone,
        taxa_juros_mensal numeric(5,4),
        valor_proposta numeric(15,2),
        valor_financiamento numeric(15,2),
        valor_entrada numeric(15,2),
        valor_prestacao numeric(15,2),
        quantidade_parcelas integer,
        carencia integer,
        status_proposta character varying(50)
        );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS transacoes (
        cod_transacao INT,
        num_conta INT,
        data_transacao TIMESTAMP,
        nome_transacao VARCHAR(50),
        valor_transacao NUMERIC
        );
    """)

    for t in ["agencias","clientes","colaborador_agencia","colaboradores","contas","propostas_credito","transacoes"]:
        cur.execute(f'TRUNCATE TABLE {t};')

    for t in ["agencias","clientes","colaborador_agencia","colaboradores","contas","propostas_credito"]:
        file_path = os.path.join(base_path, "sql", f"{t}.csv")
        with open(file_path, "r", encoding="utf-8") as f:
            cur.copy_expert(f'COPY {t} FROM STDIN WITH CSV HEADER', f)

    tx_file = os.path.join(base_path, "csv", "transacoes.csv")
    with open(tx_file, "r", encoding="utf-8") as f:
        cur.copy_expert('COPY transacoes FROM STDIN WITH CSV HEADER', f)

    conn.commit()
    cur.close()
    conn.close()



with DAG(
    dag_id="etl_banvic",   
    start_date=datetime(2025, 9, 1),
    schedule="35 4 * * *",      
    catchup=False,
    max_active_runs=1,
    tags=["banvic","etl","dw"],

) as dag:
    extrai_sql = PythonOperator(
        task_id="extrai_sql",
        python_callable=carregar_todas_as_tabelas_sql_no_datalake,
        provide_context=True
    )

    extrai_csv = PythonOperator(
        task_id="extrai_csv",
        python_callable=carregar_csv_no_datalake,
        provide_context=True
    )

    pronto_para_carregar = EmptyOperator(task_id="pronto_para_carregar")

    carrega_data_warehouse = PythonOperator(
        task_id="carrega_data_warehouse",
        python_callable=carregar_dados_no_data_warehouse,
        provide_context=True,
    )

    [extrai_sql, extrai_csv] >> pronto_para_carregar >> carrega_data_warehouse