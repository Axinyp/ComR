use anyhow::Context;
use serialport::SerialPortType;

pub fn list() -> anyhow::Result<()> {
    let ports = serialport::available_ports().context("枚举串口失败")?;
    if ports.is_empty() {
        println!("未发现串口（检查 USB 转串口驱动是否已安装）");
        return Ok(());
    }
    println!("{:<10} {:<6} 说明", "端口", "类型");
    for port in ports {
        let (kind, desc) = match port.port_type {
            SerialPortType::UsbPort(info) => {
                let mut desc = format!("USB {:04x}:{:04x}", info.vid, info.pid);
                if let Some(manufacturer) = info.manufacturer {
                    desc.push(' ');
                    desc.push_str(&manufacturer);
                }
                if let Some(product) = info.product {
                    desc.push(' ');
                    desc.push_str(&product);
                }
                if let Some(sn) = info.serial_number {
                    desc.push_str(&format!(" SN:{sn}"));
                }
                ("USB", desc)
            }
            SerialPortType::PciPort => ("PCI", String::new()),
            SerialPortType::BluetoothPort => ("蓝牙", String::new()),
            SerialPortType::Unknown => ("未知", String::new()),
        };
        println!("{:<10} {:<6} {}", port.port_name, kind, desc);
    }
    Ok(())
}
