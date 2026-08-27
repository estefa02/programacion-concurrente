use std::env;

use actix::Actor;
use common::config::{cargar_config, ConfigEstacion};

use crate::estacion_actor::EstacionActor;
use crate::tcp_server::TcpServer;

mod estacion_actor;
mod estado_slot;
mod handlers;
mod log_2pc;
mod messages;
mod messages_ring;
mod pagos_client;
mod persistencia;
mod ring_client;
mod rol_zona;
mod slot;
mod tcp_server;

fn main() {
    // El ID de esta instancia se pasa como argumento: `cargo run --bin estacion -- 1`
    let args: Vec<String> = env::args().collect();
    let id: u32 = args
        .get(1)
        .expect("Uso: estacion <id>")
        .parse()
        .expect("El id debe ser un número");

    let config = cargar_config("config/topologia.json").expect("No se pudo leer topologia.json");

    let info: ConfigEstacion = config
        .zonas
        .iter()
        .flat_map(|z| z.estaciones.iter())
        .find(|e| e.id.0 == id)
        .cloned()
        .expect("ID de estación no encontrado en topologia.json");

    let zona = config
        .zonas
        .iter()
        .find(|z| z.estaciones.iter().any(|e| e.id.0 == id))
        .cloned()
        .expect("Zona no encontrada");

    let system = actix::System::new();

    system.block_on(async move {
        let actor = EstacionActor::new(
            &info,
            &zona,
            config.pagos.addr,
            config.monto_seguridad,
            config.timeout_heartbeat_secs,
            config.timeout_alerta_horas,
            config.timeout_robo_horas,
            config.tick_robo_mins,
            config.timeout_2pc_secs,
        );
        let addr = actor.start();
        println!("[estacion {}] Arrancando en {}", id, info.addr);
        // TCP server es bloqueante; lo corremos en su propio thread para no bloquear
        // el runtime de Actix, que sigue corriendo en este thread vía system.run().
        std::thread::spawn(move || TcpServer::new(info.addr, addr).run());
    });

    system.run().unwrap();
}
