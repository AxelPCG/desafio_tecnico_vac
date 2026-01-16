"""
Filename: dashboard.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Dashboard Analítico - SiCooperative LTDA.
Visão para área de negócio com estatísticas dos dados processados.
Atende ao requisito: "Simular uma entrega para área de negócio com
uma visão analítica dos dados (ex: movimentações por tipo de cartão)".
"""

import os
from pathlib import Path
import sys

import pandas as pd

# Adicionar raiz ao path para imports
ROOT_DIR = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT_DIR))

from pyspark.sql import SparkSession

from etl.utils.spark_config import get_spark_session


def load_gold_transacoes() -> pd.DataFrame:
    """Carrega dados agregados de transações da camada Gold (Delta Lake)."""
    gold_path = ROOT_DIR / "data_lake" / "gold" / "analitico_transacoes"

    if not gold_path.exists():
        raise FileNotFoundError(
            f"Dados Gold não encontrados em: {gold_path}\n"
            "Execute o pipeline primeiro: python etl/jobs/pipeline.py"
        )

    # Delta Lake: usar Spark para ler corretamente
    spark = get_spark_session("Dashboard")
    try:
        df_spark = spark.read.format("delta").load(str(gold_path))
        return df_spark.toPandas()
    finally:
        spark.stop()


def load_gold_interacoes() -> pd.DataFrame:
    """Carrega dados agregados de interações da camada Gold."""
    gold_path = ROOT_DIR / "data_lake" / "gold" / "analitico_interacoes"

    if not gold_path.exists():
        raise FileNotFoundError(
            f"Dados de interações não encontrados em: {gold_path}\n"
            "Execute o pipeline primeiro: python etl/jobs/pipeline.py"
        )

    return pd.read_parquet(gold_path)


def load_quality_report() -> pd.DataFrame | None:
    """Carrega relatório de qualidade de dados."""
    quality_path = ROOT_DIR / "data_lake" / "quality" / "quality_report.csv"

    if not quality_path.exists():
        return None

    return pd.read_csv(quality_path)


def print_header(title: str) -> None:
    """Imprime cabeçalho formatado."""
    print("\n" + "=" * 70)
    print(f"  {title}")
    print("=" * 70)


def print_section(title: str) -> None:
    """Imprime título de seção."""
    print(f"\n--- {title} ---")


def format_currency(value: float) -> str:
    """Formata valor como moeda brasileira."""
    return (
        f"R$ {value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    )


def generate_executive_summary(df_transacoes: pd.DataFrame) -> None:
    """Gera resumo executivo para diretoria."""
    print_header("RESUMO EXECUTIVO - SICOOP")

    total_transacoes = int(df_transacoes["qtd_transacoes"].sum())
    valor_total = float(df_transacoes["valor_total"].sum())

    # Separar entradas e saídas
    df_entradas = df_transacoes[
        df_transacoes["tipo_movimento"].isin(["Credito", "PIX_Recebido"])
    ]
    df_saidas = df_transacoes[
        df_transacoes["tipo_movimento"].isin(
            ["Debito", "Boleto", "PIX_Enviado"]
        )
    ]

    total_entradas = float(df_entradas["valor_total"].sum())
    total_saidas = float(df_saidas["valor_total"].sum())

    print(f"\nTotal de Transações Processadas: {total_transacoes:,}")
    print(f"Volume Financeiro Total: {format_currency(valor_total)}")
    entradas_fmt = format_currency(total_entradas)
    saidas_fmt = format_currency(total_saidas)
    print(f"\n  + Entradas (Crédito + PIX Recebido): {entradas_fmt}")
    print(f"  - Saídas (Débito + Boleto + PIX Enviado): {saidas_fmt}")
    print(
        f"  = Saldo Líquido: {format_currency(total_entradas + total_saidas)}"
    )


def generate_report_by_account_type(df: pd.DataFrame) -> None:
    """Gera relatório de movimentações por tipo de conta."""
    print_header("ANÁLISE POR TIPO DE CONTA")

    # Agregação por tipo de conta
    by_account = (
        df.groupby("tipo_conta")
        .agg(
            {
                "valor_total": "sum",
                "qtd_transacoes": "sum",
            }
        )
        .reset_index()
    )
    by_account["ticket_medio"] = (
        by_account["valor_total"] / by_account["qtd_transacoes"]
    )
    by_account = by_account.sort_values("qtd_transacoes", ascending=False)

    print(
        "\n{:<15} {:>15} {:>12} {:>15}".format(
            "Tipo Conta", "Volume (R$)", "Qtd Trans.", "Ticket Médio"
        )
    )
    print("-" * 60)

    for _, row in by_account.iterrows():
        print(
            "{:<15} {:>15} {:>12,} {:>15}".format(
                row["tipo_conta"],
                format_currency(row["valor_total"]),
                int(row["qtd_transacoes"]),
                format_currency(row["ticket_medio"]),
            )
        )


def generate_report_by_movement_type(df: pd.DataFrame) -> None:
    """Gera relatório de movimentações por tipo de movimento."""
    print_header("ANÁLISE POR TIPO DE MOVIMENTO")

    # Agregação por tipo de movimento
    by_movement = (
        df.groupby("tipo_movimento")
        .agg(
            {
                "valor_total": "sum",
                "qtd_transacoes": "sum",
                "valor_medio": "mean",
            }
        )
        .reset_index()
    )
    by_movement = by_movement.sort_values("qtd_transacoes", ascending=False)

    print(
        "\n{:<15} {:>18} {:>10} {:>15}".format(
            "Movimento", "Volume (R$)", "Qtd", "Valor Médio"
        )
    )
    print("-" * 62)

    for _, row in by_movement.iterrows():
        print(
            "{:<15} {:>18} {:>10,} {:>15}".format(
                row["tipo_movimento"],
                format_currency(row["valor_total"]),
                int(row["qtd_transacoes"]),
                format_currency(row["valor_medio"]),
            )
        )


def generate_cross_analysis(df: pd.DataFrame) -> None:
    """Gera análise cruzada tipo_conta x tipo_movimento."""
    print_header("MATRIZ: TIPO DE CONTA x TIPO DE MOVIMENTO")

    # Pivot table
    pivot = df.pivot_table(
        index="tipo_conta",
        columns="tipo_movimento",
        values="qtd_transacoes",
        aggfunc="sum",
        fill_value=0,
    )

    print("\nQuantidade de Transações:")
    print(pivot.to_string())

    # Pivot de valores
    pivot_valor = df.pivot_table(
        index="tipo_conta",
        columns="tipo_movimento",
        values="valor_total",
        aggfunc="sum",
        fill_value=0,
    )

    print("\n\nVolume Financeiro (R$):")
    # Formatar valores
    for col in pivot_valor.columns:
        pivot_valor[col] = pivot_valor[col].apply(lambda x: format_currency(x))
    print(pivot_valor.to_string())


def generate_interacoes_report(df_interacoes: pd.DataFrame) -> None:
    """Gera relatório de interações digitais."""
    print_header("ANÁLISE DE INTERAÇÕES DIGITAIS")

    total_interacoes = int(df_interacoes["total_acoes"].sum())
    total_usuarios = int(df_interacoes["usuarios_unicos"].sum())

    print(f"\nTotal de Interações: {total_interacoes:,}")
    print(f"Usuários Únicos (por ação/plataforma): {total_usuarios:,}")

    print_section("Por Ação")
    by_acao = (
        df_interacoes.groupby("acao")
        .agg({"total_acoes": "sum", "usuarios_unicos": "sum"})
        .sort_values("total_acoes", ascending=False)
    )
    print(by_acao.to_string())

    print_section("Por Plataforma")
    by_plataforma = (
        df_interacoes.groupby("plataforma")
        .agg({"total_acoes": "sum", "usuarios_unicos": "sum"})
        .sort_values("total_acoes", ascending=False)
    )
    print(by_plataforma.to_string())


def generate_quality_report(df_quality: pd.DataFrame | None) -> None:
    """Gera relatório de qualidade dos dados."""
    print_header("RELATÓRIO DE QUALIDADE DOS DADOS")

    if df_quality is None:
        print("\nRelatório de qualidade não disponível.")
        return

    # O CSV está em formato long (table_name, metric_type, column, value)
    # Pivotar para obter total_rows e duplicate_percentage por tabela

    # Filtrar métricas de resumo (total_rows e duplicate_percentage)
    df_summary = df_quality[
        df_quality["metric_type"].isin(["total_rows", "duplicate_percentage"])
    ].copy()

    # Pivotar para formato wide
    df_pivot = df_summary.pivot_table(
        index=["table_name", "timestamp"],
        columns="metric_type",
        values="value",
        aggfunc="first",
    ).reset_index()

    print(
        "\n{:<25} {:>12} {:>15} {:>20}".format(
            "Dataset", "Registros", "% Duplicados", "Timestamp"
        )
    )
    print("-" * 75)

    for _, row in df_pivot.iterrows():
        print(
            "{:<25} {:>12,.0f} {:>14.2f}% {:>20}".format(
                row["table_name"],
                row.get("total_rows", 0),
                row.get("duplicate_percentage", 0),
                str(row["timestamp"])[:19],
            )
        )


def generate_insights(df_transacoes: pd.DataFrame) -> None:
    """Gera insights de negócio baseados nos dados."""
    print_header("INSIGHTS E RECOMENDAÇÕES")

    # Conta mais ativa
    by_account = df_transacoes.groupby("tipo_conta")["qtd_transacoes"].sum()
    conta_mais_ativa = by_account.idxmax()
    qtd_mais_ativa = by_account.max()

    # Movimento mais frequente
    by_movement = df_transacoes.groupby("tipo_movimento")[
        "qtd_transacoes"
    ].sum()
    movimento_mais_freq = by_movement.idxmax()

    # Maior ticket médio
    df_transacoes["ticket"] = (
        df_transacoes["valor_total"].abs() / df_transacoes["qtd_transacoes"]
    )
    maior_ticket = df_transacoes.loc[df_transacoes["ticket"].idxmax()]

    print("\n1. CONTA MAIS ATIVA")
    print(f"   - Tipo: {conta_mais_ativa}")
    print(f"   - Transações: {qtd_mais_ativa:,}")
    print("   - Recomendação: Focar campanhas de cross-sell neste segmento")

    print("\n2. MOVIMENTO MAIS FREQUENTE")
    print(f"   - Tipo: {movimento_mais_freq}")
    print(f"   - Transações: {by_movement[movimento_mais_freq]:,}")
    print("   - Recomendação: Otimizar UX para este tipo de operação")

    print("\n3. MAIOR TICKET MÉDIO")
    print(f"   - Conta: {maior_ticket['tipo_conta']}")
    print(f"   - Movimento: {maior_ticket['tipo_movimento']}")
    print(f"   - Valor: {format_currency(maior_ticket['ticket'])}")
    print("   - Recomendação: Avaliar perfil de clientes deste segmento")


def save_reports_to_csv(
    df_transacoes: pd.DataFrame,
    df_interacoes: pd.DataFrame,
) -> None:
    """Salva relatórios em CSV para área de negócio."""
    output_dir = ROOT_DIR / "data_lake" / "delivery" / "relatorios_negocio"
    os.makedirs(output_dir, exist_ok=True)

    # Relatório por tipo de conta
    by_account = (
        df_transacoes.groupby("tipo_conta")
        .agg(
            {
                "valor_total": "sum",
                "qtd_transacoes": "sum",
                "valor_medio": "mean",
            }
        )
        .reset_index()
    )
    by_account.to_csv(output_dir / "relatorio_por_tipo_conta.csv", index=False)

    # Relatório por tipo de movimento
    by_movement = (
        df_transacoes.groupby("tipo_movimento")
        .agg(
            {
                "valor_total": "sum",
                "qtd_transacoes": "sum",
                "valor_medio": "mean",
            }
        )
        .reset_index()
    )
    by_movement.to_csv(
        output_dir / "relatorio_por_tipo_movimento.csv", index=False
    )

    # Matriz cruzada
    df_transacoes.to_csv(output_dir / "matriz_conta_movimento.csv", index=False)

    # Interações
    df_interacoes.to_csv(output_dir / "relatorio_interacoes.csv", index=False)

    print(f"\nRelatórios CSV salvos em: {output_dir}")


def main() -> None:
    """Função principal do dashboard."""
    print("\n" + "=" * 70)
    print("       DASHBOARD ANALÍTICO - SICOOPERATIVE LTDA")
    print("       Vertical de Associação e Contas")
    print("=" * 70)

    try:
        # Carregar dados
        print("\nCarregando dados do Data Lake...")
        df_transacoes = load_gold_transacoes()
        df_interacoes = load_gold_interacoes()
        df_quality = load_quality_report()

        print(f"  - Transações: {len(df_transacoes)} registros agregados")
        print(f"  - Interações: {len(df_interacoes)} registros agregados")

        # Gerar relatórios
        generate_executive_summary(df_transacoes)
        generate_report_by_account_type(df_transacoes)
        generate_report_by_movement_type(df_transacoes)
        generate_cross_analysis(df_transacoes)
        generate_interacoes_report(df_interacoes)
        generate_quality_report(df_quality)
        generate_insights(df_transacoes)

        # Salvar CSVs para área de negócio
        save_reports_to_csv(df_transacoes, df_interacoes)

        print_header("DASHBOARD CONCLUÍDO COM SUCESSO!")
        print("\nArquivos gerados em data_lake/delivery/relatorios_negocio/:")
        print("  - relatorio_por_tipo_conta.csv")
        print("  - relatorio_por_tipo_movimento.csv")
        print("  - matriz_conta_movimento.csv")
        print("  - relatorio_interacoes.csv")

    except FileNotFoundError as e:
        print(f"\nERRO: {e}")
        print("\nExecute primeiro o pipeline ETL:")
        print("  python etl/jobs/pipeline.py")
        sys.exit(1)


if __name__ == "__main__":
    main()
