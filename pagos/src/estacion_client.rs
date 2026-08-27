use std::io::Write;
use std::net::{SocketAddr, TcpStream};

use serde::Serialize;

/// Abre una conexión TCP a la estación y envía `msg`. Fire-and-forget: los errores se
/// loguean pero no se propagan, ya que esta función se usa para notificaciones best-effort.
pub fn enviar_a_estacion(addr: SocketAddr, msg: &impl Serialize) {
    match TcpStream::connect(addr) {
        Ok(mut stream) => {
            if let Ok(json) = serde_json::to_string(msg) {
                let _ = writeln!(stream, "{}", json);
            }
        }
        Err(e) => eprintln!("[pagos] No se pudo conectar a estacion {}: {}", addr, e),
    }
}
