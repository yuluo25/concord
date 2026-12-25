fn main() -> std::io::Result<()> {
    let info = concord_platform::tcp_info(&std::io::stdin())?;
    println!(
        "{} {} {} {}",
        info.sent_bytes.expect("tcpi_bytes_sent"),
        info.retransmitted_bytes.expect("tcpi_bytes_retrans"),
        info.retransmitted_segments.expect("tcpi_total_retrans"),
        info.rtt.expect("tcpi_rtt").as_micros()
    );
    Ok(())
}
