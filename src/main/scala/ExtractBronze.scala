import org.apache.spark.sql.SparkSession
import Utils._
import java.nio.file.Paths

object ExtractBronze {
  def main(args: Array[String]): Unit = {
    val spark = getSpark("CropYield-Bronze")
    val rawPath = Paths.get("data", "raw", "crop_yield.csv").toString

    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(rawPath)

    df.printSchema()
    df.show(10, false)

    val bronzeParquet = Paths.get("data", "bronze", "crop_yield_v8_parquet").toString
    val bronzeCsv = Paths.get("data", "bronze", "crop_yield_v8_csv").toString

    df.repartition(1).write.mode("overwrite").parquet(bronzeParquet)
    df.repartition(1).write.mode("overwrite").option("header", "true").csv(bronzeCsv)

    spark.stop()
  }
}
 