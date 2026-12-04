import org.apache.spark.sql.{SparkSession, functions => F}
import org.apache.spark.sql.types.NumericType
import org.apache.spark.sql.expressions.Window
import Utils._

object TransformationSilver {
  def main(args: Array[String]): Unit = {
    val spark = getSpark("CropYield-Silver")
    import spark.implicits._

    val bronzePath = "data/bronze/crop_yield_v8_parquet"
    var df = spark.read.parquet(bronzePath)

    // Fill missing numeric values with mean
    val numericCols = df.schema.fields.filter(_.dataType.isInstanceOf[NumericType]).map(_.name)
    numericCols.foreach { col =>
      val mean = df.select(F.mean(F.col(col))).first().getDouble(0)
      df = df.na.fill(Map(col -> mean))
    }

    // Normalize units
    if (df.columns.contains("Rainfall_mm")) {
      df = df.withColumn("Rainfall_cm", F.round(F.col("Rainfall_mm") / 10.0, 2))
    }

    if (df.columns.contains("Temperature_Celsius")) {
      df = df.withColumn("Temperature_C", F.round(F.col("Temperature_Celsius"), 2))
        .drop("Temperature_Celsius")
    }

    // Cast booleans to integers
    df = df
      .withColumn("Fertilizer_Used", F.col("Fertilizer_Used").cast("boolean").cast("int"))
      .withColumn("Irrigation_Used", F.col("Irrigation_Used").cast("boolean").cast("int"))

    // Feature engineering
    val windowSpec = Window.partitionBy("Region")
    df = df
      .withColumn("Avg_Rainfall", F.round(F.avg("Rainfall_cm").over(windowSpec), 2))
      .withColumn("Rainfall_Deviation", F.round(F.col("Rainfall_cm") - F.col("Avg_Rainfall"), 2))
      .withColumn("Soil_Fertility_Index", F.round((F.col("N") + F.col("P") + F.col("K")) / 3, 2))
      .withColumn("N_to_P", F.round(F.col("N") / F.when(F.col("P") =!= 0, F.col("P")), 2))
      .withColumn("P_to_K", F.round(F.col("P") / F.when(F.col("K") =!= 0, F.col("K")), 2))
      .withColumn("N_to_K", F.round(F.col("N") / F.when(F.col("K") =!= 0, F.col("K")), 2))
      .withColumn("Support_Level", F.col("Fertilizer_Used") + F.col("Irrigation_Used"))

    val weatherValues = Seq("Sunny", "Rainy", "Cloudy")
    weatherValues.foreach { condition =>
      df = df.withColumn(s"Weather_$condition", F.when(F.col("Weather_Condition") === condition, 1).otherwise(0))
    }

    df = df.withColumn("Climate_Stress_Index",
      F.round(F.col("Rainfall_Deviation") * F.col("Temperature_C") / F.col("Days_to_Harvest"), 2))

    df.show(5, truncate = false)

    df.repartition(1).write.mode("overwrite").parquet("data/silver/crop_yield_v8_parquet")
    df.repartition(1).write.mode("overwrite").option("header", "true").csv("data/silver/crop_yield_v8_csv")

    spark.stop()
  }
}
