use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use common::estacion_id::EstacionId;
use common::estacion_info::EstacionInfo;
use common::mensajes_lider::MensajeDelLider;
use common::mensajes_ring::MensajeRing;

const TIMEOUT: Duration = Duration::from_secs(2);

fn intentar_enviar(addr: SocketAddr, json: &str) -> Result<(), String> {
    let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT)
        .map_err(|e| format!("no se pudo conectar a {addr}: {e}"))?;
    stream
        .write_all(json.as_bytes())
        .map_err(|e| format!("error al escribir a {addr}: {e}"))
}

/// Envía un MensajeRing al sucesor por TCP (una conexión por mensaje, fire-and-forget).
///
/// Si el sucesor directo no responde, intenta con los nodos siguientes en `anillo_zona`
/// de forma circular, saltando el propio nodo. Retorna `Ok(())` en cuanto alguno acepta
/// la conexión, o `Err` si todos los nodos del anillo están caídos.
pub fn enviar_al_sucesor(
    sucesor: SocketAddr,
    anillo_zona: &[EstacionInfo],
    propio_id: &EstacionId,
    msg: &MensajeRing,
) -> Result<(), String> {
    let json = serde_json::to_string(msg).map_err(|e| e.to_string())? + "\n";

    if intentar_enviar(sucesor, &json).is_ok() {
        return Ok(());
    }

    // Buscar la posición del sucesor en el anillo para continuar desde ahí.
    let n = anillo_zona.len();
    let start = anillo_zona
        .iter()
        .position(|e| e.addr == sucesor)
        .map(|pos| (pos + 1) % n)
        .unwrap_or(0);

    for i in 0..n {
        let idx = (start + i) % n;
        let candidate = &anillo_zona[idx];
        if candidate.id == *propio_id || candidate.addr == sucesor {
            continue;
        }
        if intentar_enviar(candidate.addr, &json).is_ok() {
            return Ok(());
        }
    }

    Err("ningún nodo del anillo disponible".to_string())
}

/// Envía un `MensajeDelLider` directamente a un seguidor (fire-and-forget, una conexión).
/// No tiene lógica de fallback: si el seguidor no responde, el error se retorna al caller.
pub fn enviar_a_seguidor(addr: SocketAddr, msg: &MensajeDelLider) -> Result<(), String> {
    let json = serde_json::to_string(msg).map_err(|e| e.to_string())? + "\n";
    intentar_enviar(addr, &json)
}

/// Envía un `MensajeAlLider` al líder de zona (fire-and-forget, una conexión).
pub fn enviar_al_lider(
    lider_addr: SocketAddr,
    msg: &common::mensajes_lider::MensajeAlLider,
) -> Result<(), String> {
    let json = serde_json::to_string(msg).map_err(|e| e.to_string())? + "\n";
    intentar_enviar(lider_addr, &json)
}
