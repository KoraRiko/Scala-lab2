import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object LabWork {
  def main(args: Array[String]): Unit = {

    // Spark section
    val spark = SparkSession.builder()
      .appName("FP Lab 2 – Variant 2")
      .master("local[*]")
      .getOrCreate()

    println(s"SPARK STARTED! Version: ${spark.version}")

    // Task 1
    val csvPath = "C:\\Users\\a4jus\\IdeaProjects\\FP-Lab2\\data\\india_export_import.csv"

    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(csvPath)

    println("1 Dataset loaded successfully!")

    // Task 2
    println("\n2. Column names")
    df.columns.foreach(println)

    // Task 3
    println("\n3. First 5 rows")
    df.show(5)

    // Task 4
    val sortedByCountry = df.orderBy(desc("Country"))
    println("\n4. Sorted by Country")
    sortedByCountry.show(5)

    // Task 5
    val dfClean = sortedByCountry.drop("Financial Year(end)")
    df.printSchema()
    println("\n5. Column removed")
    dfClean.printSchema()

    // Task 6
    val sortedByExport = dfClean.orderBy(desc("Export"))
    println("\n6. Top 5 by Export")
    sortedByExport.show(5)

    // Task 7
    val meanByCountry = df
      .groupBy("Country")
      .agg(mean("Trade Balance").alias("Mean_Trade_Balance"))

    val dfWithMean = df.join(meanByCountry, Seq("Country"), "left")

    println("\n7. New column added (Mean_Trade_Balance)")
    dfWithMean.select("Country", "Total Trade", "Trade Balance", "Mean_Trade_Balance")
      .show(5, truncate = false)

    // Task 8
    def getLowestValue(df: org.apache.spark.sql.DataFrame, colIndex: Int): Any = {
      val colName = df.columns(colIndex)
      df.agg(min(col(colName))).head().get(0)
    }
    // Example
    val firstColName = dfWithMean.columns(0)
    println(s"\nLowest value in column 0 ($firstColName): ${getLowestValue(dfWithMean, 0)}")

    val exportIdx = dfWithMean.columns.indexOf("Export")
    if (exportIdx >= 0) {
      println(s"Lowest Export value: ${getLowestValue(dfWithMean, exportIdx)}")
    } else {
      println("Column 'Export' not found.")
    }

    // Stop spark
    spark.stop()
    println("Spark stopped. Lab completed!")
  }
}