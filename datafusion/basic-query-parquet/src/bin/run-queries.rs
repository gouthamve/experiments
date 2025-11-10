use anyhow::Result;
use clap::Parser;
use datafusion::prelude::*;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser, Debug)]
#[command(name = "run-queries")]
#[command(about = "Run benchmark queries on NYC Taxi data using DataFusion", long_about = None)]
struct Args {
    /// Data format to query (parquet, vortex, or both)
    #[arg(short, long, default_value = "vortex")]
    format: String,

    /// Data directory containing the files
    #[arg(short, long, default_value = "data")]
    data_dir: PathBuf,

    /// Enable verbose output
    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let formats: Vec<&str> = if args.format == "both" {
        vec!["parquet", "vortex"]
    } else {
        vec![args.format.as_str()]
    };

    for format in formats {
        println!("\n{:=<60}", "");
        println!("Running queries on {} format", format.to_uppercase());
        println!("{:=<60}\n", "");

        let start = Instant::now();
        let ctx = create_context(&args.data_dir, format, args.verbose).await?;
        let setup_time = start.elapsed();

        if args.verbose {
            println!("Context setup completed in {:.2}s\n", setup_time.as_secs_f64());
        }

        // Run all 5 queries
        run_query_1(&ctx, args.verbose).await?;
        run_query_2(&ctx, args.verbose).await?;
        run_query_3(&ctx, args.verbose).await?;
        run_query_4(&ctx, args.verbose).await?;
        run_query_5(&ctx, args.verbose).await?;

        println!("\nTotal setup time: {:.2}s\n", setup_time.as_secs_f64());
    }

    Ok(())
}

async fn create_context(data_dir: &PathBuf, format: &str, verbose: bool) -> Result<SessionContext> {
    let ctx = SessionContext::new();

    match format {
        "parquet" => {
            if verbose {
                println!("Loading Parquet files...");
            }

            // Register both parquet files
            let file1 = data_dir.join("yellow_tripdata_2024-01.parquet");
            let file2 = data_dir.join("yellow_tripdata_2024-02.parquet");

            // Register first file
            ctx.register_parquet(
                "taxi_jan",
                file1.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await?;

            // Register second file
            ctx.register_parquet(
                "taxi_feb",
                file2.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await?;

            // Create a union view with both files
            let sql = "CREATE OR REPLACE VIEW nyc_taxi AS \
                       SELECT * FROM taxi_jan \
                       UNION ALL \
                       SELECT * FROM taxi_feb";

            ctx.sql(sql).await?.collect().await?;
        }
        "vortex" => {
            if verbose {
                println!("Loading Vortex files...");
            }

            use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
            use std::sync::Arc;
            use vortex_datafusion::VortexFormat;

            // Create Vortex format
            let vortex_format = Arc::new(VortexFormat::default());

            // Register both vortex files
            let file1 = data_dir.join("yellow_tripdata_2024-01.vortex");
            let file2 = data_dir.join("yellow_tripdata_2024-02.vortex");

            // Create listing options
            let listing_options = ListingOptions::new(vortex_format.clone())
                .with_file_extension("vortex");

            // Register first file
            let file1_abs = std::fs::canonicalize(&file1)?;
            let file1_url = ListingTableUrl::parse(format!("file://{}", file1_abs.display()))?;
            let file1_config = ListingTableConfig::new(file1_url)
                .with_listing_options(listing_options.clone())
                .infer_schema(&ctx.state())
                .await?;
            let file1_table = ListingTable::try_new(file1_config)?;
            ctx.register_table("taxi_jan", Arc::new(file1_table))?;

            // Register second file
            let file2_abs = std::fs::canonicalize(&file2)?;
            let file2_url = ListingTableUrl::parse(format!("file://{}", file2_abs.display()))?;
            let file2_config = ListingTableConfig::new(file2_url)
                .with_listing_options(listing_options)
                .infer_schema(&ctx.state())
                .await?;
            let file2_table = ListingTable::try_new(file2_config)?;
            ctx.register_table("taxi_feb", Arc::new(file2_table))?;

            // Create union view
            let sql = "CREATE OR REPLACE VIEW nyc_taxi AS \
                       SELECT * FROM taxi_jan \
                       UNION ALL \
                       SELECT * FROM taxi_feb";

            ctx.sql(sql).await?.collect().await?;
        }
        _ => anyhow::bail!("Invalid format: {}. Use 'parquet', 'vortex', or 'both'", format),
    }

    if verbose {
        println!("Data loaded successfully\n");
    }

    Ok(ctx)
}

async fn run_query_1(ctx: &SessionContext, verbose: bool) -> Result<()> {
    println!("Query 1: Total trip count");
    println!("{:-<60}", "");

    let sql = "SELECT COUNT(*) as total_trips FROM nyc_taxi";

    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    if verbose {
        println!("SQL: {}", sql);
        println!();
    }

    // Print results
    arrow::util::pretty::print_batches(&results)?;
    println!("Execution time: {:.3}s\n", elapsed.as_secs_f64());

    Ok(())
}

async fn run_query_2(ctx: &SessionContext, verbose: bool) -> Result<()> {
    println!("Query 2: Average fare by hour of day");
    println!("{:-<60}", "");

    let sql = "
        SELECT
            EXTRACT(HOUR FROM tpep_pickup_datetime) AS hour,
            COUNT(*) AS trip_count,
            ROUND(AVG(total_amount), 2) AS avg_fare,
            ROUND(AVG(trip_distance), 2) AS avg_distance
        FROM nyc_taxi
        WHERE total_amount > 0
        GROUP BY EXTRACT(HOUR FROM tpep_pickup_datetime)
        ORDER BY hour
    ";

    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    if verbose {
        println!("SQL: {}", sql);
        println!();
    }

    // Print results
    arrow::util::pretty::print_batches(&results)?;
    println!("Execution time: {:.3}s\n", elapsed.as_secs_f64());

    Ok(())
}

async fn run_query_3(ctx: &SessionContext, verbose: bool) -> Result<()> {
    println!("Query 3: Top 10 pickup locations by trip count");
    println!("{:-<60}", "");

    let sql = "
        SELECT
            \"PULocationID\" AS pickup_location,
            COUNT(*) AS trip_count,
            ROUND(AVG(total_amount), 2) AS avg_fare,
            ROUND(AVG(trip_distance), 2) AS avg_distance
        FROM nyc_taxi
        GROUP BY \"PULocationID\"
        ORDER BY trip_count DESC
        LIMIT 10
    ";

    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    if verbose {
        println!("SQL: {}", sql);
        println!();
    }

    // Print results
    arrow::util::pretty::print_batches(&results)?;
    println!("Execution time: {:.3}s\n", elapsed.as_secs_f64());

    Ok(())
}

async fn run_query_4(ctx: &SessionContext, verbose: bool) -> Result<()> {
    println!("Query 4: Average tip percentage by passenger count and payment type");
    println!("{:-<60}", "");

    let sql = "
        SELECT
            passenger_count,
            payment_type,
            COUNT(*) AS trip_count,
            ROUND(AVG(tip_amount), 2) AS avg_tip,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(tip_amount / NULLIF(fare_amount, 0)) * 100, 2) AS avg_tip_percentage
        FROM nyc_taxi
        WHERE fare_amount > 0 AND passenger_count > 0
        GROUP BY passenger_count, payment_type
        HAVING COUNT(*) > 100
        ORDER BY passenger_count, payment_type
    ";

    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    if verbose {
        println!("SQL: {}", sql);
        println!();
    }

    // Print results
    arrow::util::pretty::print_batches(&results)?;
    println!("Execution time: {:.3}s\n", elapsed.as_secs_f64());

    Ok(())
}

async fn run_query_5(ctx: &SessionContext, verbose: bool) -> Result<()> {
    println!("Query 5: Trip distribution and average fare by distance buckets");
    println!("{:-<60}", "");

    let sql = "
        SELECT
            FLOOR(trip_distance) AS distance_bucket,
            COUNT(*) AS trip_count,
            ROUND(AVG(total_amount), 2) AS avg_fare,
            ROUND(AVG(tip_amount), 2) AS avg_tip,
            ROUND(AVG(EXTRACT(EPOCH FROM (tpep_dropoff_datetime - tpep_pickup_datetime))) / 60, 2) AS avg_duration_minutes
        FROM nyc_taxi
        WHERE trip_distance > 0 AND trip_distance < 50
          AND total_amount > 0
          AND tpep_dropoff_datetime > tpep_pickup_datetime
        GROUP BY FLOOR(trip_distance)
        ORDER BY distance_bucket
        LIMIT 50
    ";

    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    if verbose {
        println!("SQL: {}", sql);
        println!();
    }

    // Print results
    arrow::util::pretty::print_batches(&results)?;
    println!("Execution time: {:.3}s\n", elapsed.as_secs_f64());

    Ok(())
}
