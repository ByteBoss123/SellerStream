import sqlite3

from .pipeline import DB_PATH


def main() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        print("Top sellers by revenue")
        for row in conn.execute("SELECT * FROM seller_kpi ORDER BY revenue DESC LIMIT 10"):
            print(row)
        print("\nPipeline runs")
        for row in conn.execute("SELECT batch_date,status,source_rows,rejected_rows,duration_ms FROM pipeline_audit"):
            print(row)


if __name__ == "__main__":
    main()
