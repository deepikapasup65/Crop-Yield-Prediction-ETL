import org.apache.spark.sql.{SparkSession, functions => F}
import Utils._

object EnrichGold {
  def main(args: Array[String]): Unit = {
    val spark = getSpark("CropYield-Gold")
    import spark.implicits._

    val silverPath = "data/silver/crop_yield_v8_parquet"
    val df = spark.read.parquet(silverPath)

    // Select relevant columns for Gold layer
    val selectedCols = Seq(
      "Crop", "Region", "Soil_Type",
      "Rainfall_cm", "Temperature_C", "Rainfall_Deviation",
      "Soil_Fertility_Index", "N_to_P", "P_to_K", "N_to_K",
      "Support_Level", "Climate_Stress_Index",
      "Yield_tons_per_hectare"
    ).filter(df.columns.contains)

    val goldDF = df.select(selectedCols.map(F.col): _*)

    goldDF.show(5, truncate = false)

    // ✅ Save Gold Parquet
    goldDF
      .repartition(1)
      .write
      .mode("overwrite")
      .parquet("data/gold/crop_yield_v8_parquet")

    // ✅ Save Gold CSV
    goldDF
      .repartition(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("data/gold/crop_yield_v8_csv")

    spark.stop()
  }
}
 