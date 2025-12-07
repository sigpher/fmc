use std::{fs, sync::Arc, time::Duration};

use config::Config;
use futures::{StreamExt, stream};
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use sqlx::{Pool, Sqlite, sqlite::SqlitePoolOptions};
use tokio::sync::Semaphore;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let settings = Config::builder()
        .add_source(config::File::with_name("settings"))
        .build()?;

    // 初始化日志
    tracing_subscriber::fmt::init();

    // 数据库连接池
    let pool = SqlitePoolOptions::new()
        .max_connections(10)
        .connect("sqlite:standards.db?mode=rwc")
        .await?;
    init_database(&pool).await?;
    let base_url = settings.get_string("base_url")?;

    let standards = crawl_standards(&base_url).await?;
    // 并发插入数据库（限制并发数）
    let semaphore = Arc::new(Semaphore::new(5)); // 同时最多5个数据库操作
    let pool = Arc::new(pool);
    let results: Vec<_> = stream::iter(standards)
        .map(|standard| {
            let pool = Arc::clone(&pool);
            let permit = Arc::clone(&semaphore);
            async move {
                // 获取信号量许可，限制并发数
                let _permit = permit.acquire().await.unwrap();
                insert_standard(&pool, standard).await
            }
        })
        .buffer_unordered(5) // 并发处理5个
        .collect()
        .await;
    // 统计成功和失败的数量
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    let error_count = results.iter().filter(|r| r.is_err()).count();

    println!("爬取完成！成功: {}, 失败: {}", success_count, error_count);

    // 输出一些错误信息
    for error in results.iter().filter_map(|r| r.as_ref().err()) {
        eprintln!("插入错误: {}", error);
    }
    Ok(())
}

async fn init_database(pool: &Pool<Sqlite>) -> Result<(), sqlx::Error> {
    let create_standards_sql: String = fs::read_to_string("./create_standards.sql")?;
    sqlx::query(&create_standards_sql).execute(pool).await?;

    println!("数据库初始化完成");
    Ok(())
}

async fn crawl_standards(url: &str) -> Result<Vec<Standard>, Box<dyn std::error::Error>> {
    println!("开始爬取： {}", url);
    // 创建HTTP客户端，设置用户代理和超时
    let client = reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
        .timeout(Duration::from_secs(30))
        .build()?;
    // 获取页面内容
    let response = client.get(url).send().await?;
    let html_content = response.text().await?;

    // 解析HTML
    let document = Html::parse_document(&html_content);

    // 选择表格行（根据实际页面结构调整选择器）
    let table_selector = Selector::parse("table.table").unwrap();
    let row_selector = Selector::parse("tr").unwrap();
    let td_selector = Selector::parse("td").unwrap();
    let a_selector = Selector::parse("a").unwrap();

    let table = document.select(&table_selector).next().unwrap();
    let rows = table.select(&row_selector);

    let mut standards = Vec::new();

    for row in rows.skip(1) {
        // 跳过表头
        let cells: Vec<_> = row.select(&td_selector).collect();

        if cells.len() >= 6 {
            // 提取标准号
            let standard_number = cells[0].text().collect::<String>().trim().to_string();

            // 提取中文名称
            let chinese_name = cells[1].text().collect::<String>().trim().to_string();

            // 提取英文名称
            let english_name = cells[2].text().collect::<String>().trim().to_string();

            // 提取发布日期
            let publish_date = cells[3].text().collect::<String>().trim().to_string();
            let publish_date = if publish_date.is_empty() {
                None
            } else {
                Some(publish_date)
            };

            // 提取实施日期
            let implementation_date = cells[4].text().collect::<String>().trim().to_string();
            let implementation_date = if implementation_date.is_empty() {
                None
            } else {
                Some(implementation_date)
            };

            // 提取下载链接
            let download_link = cells[5]
                .select(&a_selector)
                .next()
                .and_then(|a| a.value().attr("href"))
                .map(|href| {
                    if href.starts_with("http") {
                        href.to_string()
                    } else {
                        format!("https://down.foodmate.net{}", href)
                    }
                });

            let standard = Standard {
                id: None,
                standard_number,
                chinese_name,
                english_name,
                publish_date,
                implementation_date,
                download_link,
                category: "食品标准".to_string(),
            };

            standards.push(standard);
        }
    }
    println!("爬取到 {} 条标准记录", standards.len());
    Ok(standards)
}

async fn insert_standard(
    pool: &Pool<Sqlite>,
    standard: Standard,
) -> Result<(), Box<dyn std::error::Error>> {
    // 检查是否已存在
    let exists: Option<(i64,)> =
        sqlx::query_as("ELECT id FROM standards WHERE standard_number = ?")
            .bind(&standard.standard_number)
            .fetch_optional(pool)
            .await?;

    if let Some((_id,)) = exists {
        // 更新现有记录
        sqlx::query(
            r#"
            UPDATE standards SET
                chinese_name = ?,
                english_name = ?,
                publish_date = ?,
                implementation_date = ?,
                download_link = ?,
                category = ?
            WHERE standard_number = ?
            "#,
        )
        .bind(&standard.chinese_name)
        .bind(&standard.english_name)
        .bind(&standard.publish_date)
        .bind(&standard.implementation_date)
        .bind(&standard.download_link)
        .bind(&standard.category)
        .bind(&standard.standard_number)
        .execute(pool)
        .await?;
        println!("插入新标准: {}", standard.standard_number);
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
struct Standard {
    id: Option<i64>,
    standard_number: String,
    chinese_name: String,
    english_name: String,
    publish_date: Option<String>,
    implementation_date: Option<String>,
    download_link: Option<String>,
    category: String,
}
