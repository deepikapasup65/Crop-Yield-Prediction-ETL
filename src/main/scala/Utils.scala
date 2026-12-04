import org.apache.spark.sql.SparkSession

object Utils {
  def getSpark(appName: String): SparkSession = {
    SparkSession.builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.local.dir", "C:/spark-temp")
      .getOrCreate()
  }
}