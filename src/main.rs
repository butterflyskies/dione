#[tokio::main]
async fn main() -> color_eyre::eyre::Result<()> {
    color_eyre::install()?;
    dione::startup::run().await?;
    Ok(())
}
