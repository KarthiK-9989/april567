import org.apache.spark.SparkConf
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{abs, add_months, avg, base64, broadcast, ceil, coalesce, col, count, current_date, current_timestamp, date_add, date_format, date_sub, datediff, dayofmonth, dayofweek, dense_rank, desc, floor, format_string, instr, lag, lead, lit, lpad, ltrim, max, month, months_between, pow, rand, randn, rank, regexp_extract, round, row_number, rpad, rtrim, sqrt, substring, substring_index, sum, to_date, to_timestamp, translate, trim, trunc, unbase64, upper, weekofyear, when, year}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession, functions}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}


object march3 {

  def main(args: Array[String]): Unit = {



    //    1stway

    val spark = SparkSession.builder()
      .appName("spark-program")
      .master("local[1]")
      .getOrCreate()


//    val ddlschema="id Int,name String,salary Int,city String"


   val df=spark.read
     .format("csv")
     .option("header",true)
     .option("path","C:/Users/Karthik Kondpak/Documents/apr13demo.csv")
     .load()

    val window=Window.orderBy(col("id")).rowsBetween(Window.unboundedPreceding,Window.currentRow)

    val res=df.select(

      col("id"),
      col("name"),
      col("salary"),
      sum(col("salary")).over(window).alias("running salary")



    ).show()


//     val df2=df.rdd
//
//       df2.saveAsTextFile("C:/Users/Karthik Kondpak/Documents/apr145")



//
//     <35 --poor
//
//    >35 and less than 49 mid
//
//    >49 ricj
//
//
//    df.show()


//    def category_Status(df:DataFrame):DataFrame={
//
//      df.select(
//
//        col("id"),
//        col("name"),
//        col("salary"),
//        when(col("salary")<35,lit("poor"))
//          .when(col("salary")>35 && col("salary")<49,lit("mid"))
//          .otherwise("rich").alias("status")
//
//      )
//
//
//    }
//
//    category_Status(df).show()

//    df.select(
//      col("id"),
//      col("name"),
//      col("salary"),
//      when(col("salary")<35,lit("poor"))
//        .when(col("salary")>35 && col("salary")<49,lit("mid"))
//        .otherwise("rich").alias("status")
//
//    ).show()


//    df.createOrReplaceTempView("karthik")
//
//    spark.sql(
//
//      """
//         select id ,name ,age ,
//         case
//          when age>55 then "eligible"
//          else "not-eligible"
//
//         end status
//         from karthik
//
//        """
//    ).show()

    //
//    val df1=spark.read
//      .format("csv")
//      .option("header",true)
//      .option("path","C:/Users/Karthik Kondpak/Documents/info.csv")
//      .load()
//

//    df1.show()



//
//    val joincondition=df("id")===df1("id")
//
//    val jointype="inner"
//
//
//    val joineddf=df.join(broadcast(df1),joincondition,jointype).drop(df1("id"))
//
//    joineddf.show()
////    df.createOrReplaceTempView("karthik")
//
//
//    df.write
//      .format("csv")
//      .option("header",true)
//      .bucketBy(4,"id")
//      .option("path","C:/Users/Karthik Kondpak/Documents/apr162026")
//      .saveAsTable("karthik")











    //    import spark.implicits._
//
//
//
//    val df =List((
//      "U001"," john.doe@gmail.com","2024-01-01","2024-03-01"),
//      ("U002", "jane.smith@outlook.com","2024-02-15","2024-03-10"),
//      ( "U003", "alice.jones@yahoo.org","2024-03-01","2024-03-20")
//
//    ).toDF("user_id","email","signup_date","last-login")
//
//
//    df.withColumn("email_domain",
//      regexp_extract(
//        col("email"),"@([A-Za-z.]+)",1)
//
//      ).dropDuplicates("user_id")
//      .groupBy(
//
//      col("email_domain")
//    ).agg(
//      count(
//        col("user_id")
//      ),avg(
//        abs(datediff(
//          col("signup_date"),col("last-login").alias("avg_days")
//        )
//      ))).withColumn("email_domain",
//          upper(col("email_domain"))
//        )
//      .filter(col("email_domain").endsWith(".ORG")).show()
//
//
//
//




//    val res=data.select(regexp_extract(col("name"),"([A-Za-z]+)",1).as("url"),
//
//      regexp_extract(col("name"),"//([A-Za-z.]+)",1).as("domain"),
//      regexp_extract(col("name"),"([A-Za-z]+)$",1).as("page")
//
//    ).show()




//    val data = List(
//      (101, "  ravi kumar ", "hyderabad", "2024-01-15", 12500.567, "delivered"),
//      (102, "ANITA REDDY", "chennai", "2024-02-20", 8500.345, "returned"),
//      (103, "mohan Rao", "hyderabad", "2024-03-10", 15600.899, "delivered"),
//      (104, "Suresh Babu", "bangalore", "2024-01-25", 6200.5, "cancelled"),
//      (105, "kiran  Das", "chennai", "2024-02-14", 9800.756, "delivered")
//    )
//
//
//    val df = spark.createDataFrame(data).toDF("order_id", "customer_name", "city", "order_date", "amount", "status")






    import spark.implicits._
    //
    //
    //        val data=List((1," kumar "))
    //
    //     val df=spark.createDataFrame(data).toDF("id","fs")
    //
    //
    //
    //    df.select(
    //      functions.length(trim(col("fs")))
    //    ).show()


    //    val df = Seq(("information")).toDF("col1")
    //    df.select(substring(col("col1"),2,3)).show()


    //    val df = Seq(("abc.def.ghi")).toDF("col1")
    //    df.select(substring_index(col("col1"), ".", 3).as("sub_index")).show()


    //    val df = Seq(("Hello")).toDF("col1")
    ////    df.select(instr(col("col1"), "World").as("pos")).show()

    //
    //    val df = Seq(("123-456-7890")).toDF("col1")
    //    df.select(translate(col("col1"), "1234567890", "ABCDEFGHIJ").as("translated")).show()

    //    df.select(lpad(col("col1"), 15, "123456").as("lpad"), rpad(col("col1"), 15, "23456").as("rpad")).show()


    //    val df = Seq(("John")).toDF("name")
    //    val encodedDf = df.select(base64(col("name")).as("base64"))
    //   encodedDf.select(unbase64(col("base64")).cast("string").as("decoded")).show()


    //    val df = List((10, 3)).toDF("a", "b")
    //    df.select(
    //      (col("a") + col("b")).as("add"),
    //      (col("a") - col("b")).as("subtract"),
    //      (col("a") * col("b")).as("multiply"),
    //      (col("a") / col("b")).as("divide"),
    //      (col("a") % col("b")).as("modulus")
    //    ).show()


    //    val df = List((-10)).toDF("a")
    //    df.select(abs(col("a")).as("abs")).show()


    //    val df = Seq((2.3)).toDF("a")
    //    df.select(floor(col("a")).as("ceil")).show()


    //    val df = Seq((2.346)).toDF("a")
    //    df.select(round(col("a"), 2).as("round")).show()


    //    val df = Seq((16)).toDF("a")
    //    df.select(sqrt(col("a")).as("sqrt")).show()
    //
    //
    //    val df = Seq((2, 3)).toDF("a", "b")
    ////    df.select(pow(col("a"), col("b")).as("power")).show()
    //
    //
    //
    //    df.select(rand().as("uniform"), randn().as("normal")).show()


    //    spark=SparkSession.Builder().appName("spark-program").getOrCreate()

    //    val data=List(
    //    (101,"  Ravi Kumar  ","HYDERABAD","2024-01-15",45000.567),
    //    (102,"Anita Sharma","mumbai","2023-11-20",52000.2),
    //    (103,"john david","Bangalore","2022-05-10",4500.345),
    //    (104,"SITA REDDY","chennai","2021-09-30",72000.999)
    //    )


    //    val data5=List(
    //    (1,"ord_101","2024-02-10",5,200.456),
    //    (2,"ORD_102","2024-01-05",2,150.2),
    //    (3,"ord_103","2023-12-01",10,99.999),
    //    (4,"ORD_104","2022-06-15",1,500.888)
    //    ).toDF("id","order_id","date","quantity","amount")

//
//    def clean_string_column(df: DataFrame): DataFrame = {
//      df.withColumn(
//        "customer_name", upper(trim(col("customer_name")))
//      ).withColumn(
//        "city", upper(trim(col("city")))
//      )
//    }
//
//    def process_date_columns(df: DataFrame): DataFrame = {
//      df.withColumn("order_date", to_date(col("order_date")))
//        .withColumn("order_year", year(col("order_date")))
//        .withColumn("order_month", month(col("order_date")))
//        .withColumn(
//          "quarter_flag",
//          when(month(col("order_date")).between(1, 3), "Q1")
//            .otherwise("other")
//        )
//    }
//
//
//    process_date_columns(df).show()
//
//
//
//
//    def process_amount(df: DataFrame): DataFrame = {
//      df.withColumn(
//        "status_amount",
//        when(col("amount") > 15000, lit("highvalue"))
//          .when(col("amount").between(8000, 15000), lit("medium"))
//          .otherwise("low")
//      )
//
//    }
//
//
//    def process_status(df: DataFrame): DataFrame = {
//      df.withColumn(
//        "process_status",
//        when(col("status") === "delivered", lit("success"))
//          .when(col("status").isin("returned", "cancelled"), lit("failed"))
//          .otherwise("unknown")
//      )
//    }
//
//    def city_level_metrics(df: DataFrame): DataFrame = {
//      df.groupBy("city", "order_year").agg(
//        count(col("order_id")).alias("total_orders"),
//        sum(col("amount")).alias("total_revenue"),
//        avg(col("amount")).alias("avg_value_oforders"),
//        sum(
//          when(col("status") === "delivered", 1).otherwise(0)
//        ).alias("delivered_orders"),
//        sum(
//          when(col("status") === "delivered", col("amount")).otherwise(0)
//        ).alias("delivered_revenue")
//      )
//    }
//
//
//
//    def main_transformation(df: DataFrame): DataFrame = {
//      clean_string_column(df)
//      process_date_columns(df)
//      process_amount(df)
//      process_status(df)
//      city_level_metrics(df)
//
//  }

//    val df_transformed = main_transformation(df)
//
//    df_transformed.show()








//    df4.select(
//      trim(upper(col("name"))).alias("name"),
//      upper(col("city")).alias("city"),
//      year(to_date(col("date"))).alias("joing_year"),
//      round(col("amount"),2).alias("salary"),
//      when(col("amount")>6000,lit("high")).
//        when((col("amount")>4500) && (col("amount")<=6000),"medium" )
//        .otherwise("low").alias("status")
//    ).show()








//    data5.withColumn(
//      "total_amount",
//
//      col("amount")*col("quantity")
//
//    ).select(
//
//
//      upper(col("order_id")).alias("order_id"),
//
//      month(col("date")).alias("order_month"),
//      round(col("total_amount"),2).alias("amount"),
//      when(col("total_amount")>300,"bulk")
//        .when( (col("total_amount")>300) && (col("total_amount")<=1000),"medium")
//        .otherwise("low").alias("status")
//
//
//
//
//    ).show()
















    //    df.where(
//
//      col("fs").startsWith("k")
//
//
//
//
//    ).show()
//
//
//
//    df.where(
//
//      col("fs").like("%k")
//
//
//
//
//    ).show()




//
//
//
//        df.select(functions.concat(col("fs"),lit(" "),col("ls"),lit(" "),col("details"),lit(" "),col("position"))).show(false)
//
//    df.select(functions.concat_ws("|",col("fs"),col("ls"),col("details"),col("position"))).show(false)


//    df.select(functions.length(col("fs")).as("length")).show()
//
//    df.select(functions.upper(col("fs")).as("length")).show()
//
//
//    df.select(functions.lower(col("fs")).as("length")).show()
//
//
//
//    df.select(functions.initcap(col("fs")).as("length")).show()



//        df.select(dayofweek(col("dob")).isin(1,7)).show()
//
//
//       df.filter(
//
//         dayofweek(col("dob"))===7 ||
//           dayofweek(col("dob"))===1
//
//
//       )






//
//      val df3=df2.select(year(col("date2")),month(col("date2")),dayofmonth(col("date2"))).show()

//    val df3=df2.select(weekofyear(col("date2")),dayofmonth(col("date2")),dayofweek(col("date2"))).show()




//    val df3=df2.select(date_format(col("date2"),"yyyy/MM/dd"),date_format(col("date2"),"yyyy.MM.dd")).show()

//
//    val df3=df2.select(trunc(col("date2"),"year")).show()

















    import spark.implicits._

//    2nd way
//    ======
//    val sparkconf=new SparkConf()
//       sparkconf.set("spark.app.name","spark-program")
//       sparkconf.set("spark.master","local[*]")
//
//
//      val  spark=SparkSession.builder()
//    .config(sparkconf)
//     .getOrCreate()


//    val data=List( (1,"mohan",56),(2,"vinay",66))
//
//
//    val df=spark.createDataFrame(data).toDF("id","name","age")
//
//
//    df.show()

//
//    val ddlschema="id Int,name String,salary Int,city String"
//
//    val pgschema=StructType(List(
//
//      StructField("id",IntegerType,true),
//    StructField("name",StringType,true),
//    StructField("salary",IntegerType,true),
//    StructField("city",StringType,true)
//    ))
//
//    val df=spark.read
//     .format("parquet")
//     .option("header",true)
//      .schema(ddlschema)
//     .option("path","C:/Users/Karthik Kondpak/Documents/march74/part-00000-3f30b5c6-0432-4a5e-ba62-39f127cb3751-c000.snappy.parquet")
//     .load()
//
//    df.show()
// UTF-8 ----encoding/decoding algoirthm  200 plus

//    df.write
//      .format("orc")
//       .option("header",true)
//      .option("path","C:/Users/Karthik Kondpak/Documents/march75")
//      .save()


//
//
//    val window=Window.orderBy(col("salary"))
//
//    val res=df.select(col("id"),col("name"),col("salary"),col("city"),sum(col("salary")).over(window))


//
//    val ratingData = List(
//      ("User1", "Movie1", 4.5),
//      ("User1", "Movie2", 3.5),
//      ("User1", "Movie3", 2.5),
//      ("User1", "Movie4", 4.0),
//      ("User1", "Movie5", 3.0),
//      ("User1", "Movie6", 4.5),
//      ("User2", "Movie1", 3.0),
//      ("User2", "Movie2", 4.0),
//      ("User2", "Movie3", 4.5),
//      ("User2", "Movie4", 3.5),
//      ("User2", "Movie5", 4.0),
//      ("User2", "Movie6", 3.5)
//    )
//
//
//    val df=spark.createDataFrame(ratingData)
//
//
//      val df2=df.toDF("User", "Movie", "Rating")
//
//
//
//    val window=Window.partitionBy(col("User")).orderBy(col("Rating")).rowsBetween(0,3)
//
//    val res=df2.select(col("User"), col("Movie"), col("Rating"),avg(col("Rating")).over(window))
//
//
//   res.show()



//    val salesData = List(
//      ("Product1", "Category1", 100),
//      ("Product2", "Category2", 200),
//      ("Product3", "Category1", 150),
//      ("Product4", "Category3", 300),
//      ("Product5", "Category2", 250),
//      ("Product6", "Category3", 180)
//    )
//
//      val df=spark.createDataFrame(salesData)
//
//
//     val df2=df.toDF("Product", "Category", "Revenue")
//
//
//      df2.withColumnRenamed("Product","Product_name")
//
//
//   val df3= df2.select(col("Product").alias("Product_name"))
//
//    df3.show()



    scala.io.StdIn.readInt()

////
//    df3.show()

//      +--------+---------+-------+
//    | Product| Category|Revenue|
//    +--------+---------+-------+
//    |Product1|Category1|    100|
//      |Product2|Category2|    200|
//      |Product3|Category1|    150|
//      |Product4|Category3|    300|
//      |Product5|Category2|    250|
//      |Product6|Category3|    180|
//      +--------+---------+-------+


//
//   df2.withColumn("status",
//     when(col("Revenue")<=150,"poor")
//       .when (col("Revenue")>150 && col("Revenue")<300,"Mid")
//       .otherwise("Rich")
//   ) .show()

//
//    roduct| Category|Revenue|status|
//      +--------+---------+-------+------+
//    |Product1|Category1|    100|  poor|
//      |Product2|Category2|    200|   Mid|
//      |Product3|Category1|    150|  poor|
//      |Product4|Category3|    300|  Rich|
//      |Product5|Category2|    250|   Mid|
//      |Product6|Category3|    180|   Mid|
//      +--------+---------+-------+------+

//    df2.show()






//
//
//    val window=Window.partitonBy(col("Category")).orderBy(desc("Revenue"))
//
//    val toatlrevenue=df.seelct(col1,col2,sum(col("Revenue")).over(window))


//    val window=Window.partitionBy(col("Category")).orderBy(desc("Revenue"))
//
//    val res=salesData.select(col("Product"),col("Category"),col("Revenue"),lag(col("Revenue"),1).over(window).alias("status"))
//
//    res.show()

//
//   val df2=salesData.groupBy(col("Category")).agg(sum(col("Revenue"))).show()





    //    df.select(col("id"),sum(col("salary"))).show()





//    df.select(col("id"),col("name"),col("salary"),
//
//      when(col("salary")>5000,"rich")
//        .when(col("salary")>1000 and col("salary")<=5000,"mid")
//        .otherwise("poor").alias("status")
//    ).show()



//    df.createOrReplaceTempView("karthik")
//
//
//    spark.sql(
//      """
//     select id,name,salary,city,
//         case
//         when salary>5000 then "rich"
//         when salary>1000 and salary<=5000 then "mid"
//         else "poor"
//
//         end status
//         from
//         karthik
//
//
//
//       """
//
//
//
//
//
//    ).show()




    //    df.write
//      .format("csv")
//      .option("header",true)
//      .mode(SaveMode.Ignore)
//      .option("path","C:/Users/Karthik Kondpak/Documents/march81")
//      .save()


  }
}
