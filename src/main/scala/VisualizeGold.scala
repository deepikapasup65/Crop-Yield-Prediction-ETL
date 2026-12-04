package visualizgold

import org.apache.spark.sql.DataFrame

object VisualizGold {
  def showSummary(df: DataFrame): Unit = {
    df.groupBy("crop")
      .avg("yield")
      .show()

    df.groupBy("region")
      .avg("soil_fertility_index")
      .show()
  }
}
