"""T08 (Hoà) — Đọc PaySim CSV trên HDFS, ghi Parquet vào bảng fraud.transactions_raw."""
from src.common.config import CURATED_PATH, RAW_PATH
from src.common.schema import PAYSIM_SCHEMA
from src.common.spark import get_spark

PAYSIM_ROWS = 6_362_620  # số dòng của PaySim (ealaxi/paysim1)


def main() -> None:
    spark = get_spark("paysim-ingestion")
    out = f"{CURATED_PATH}/transactions_raw"
    (spark.read.csv(RAW_PATH, header=True, schema=PAYSIM_SCHEMA, mode="FAILFAST")  # giá trị sai schema thì báo lỗi, không đổi thành null
         .write.mode("overwrite").parquet(out))
    rows = spark.read.parquet(out).count()  # đếm lại file đã ghi, không đếm CSV
    print("rows:", rows)
    if rows != PAYSIM_ROWS:
        raise SystemExit(f"Sai số dòng: có {rows}, cần {PAYSIM_ROWS} (thiếu file hoặc file lỗi?)")


if __name__ == "__main__":
    main()
