use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use actix::Actor;
use common::config::cargar_config;
use common::estacion_id::EstacionId;

use pagos::log_actor::LogActor;
use pagos::pagos_coordinador_actor::PagosCoordinadorActor;
use pagos::recovery::realizar_recovery;
use pagos::tcp_server::TcpServer;

fn main() {
    let config = cargar_config("config/topologia.json").expect("No se pudo leer topologia.json");

    let log_path = "pagos.log";

    // Mapa estacion_id → addr TCP, construido desde la topología.
    let estacion_addr: HashMap<EstacionId, SocketAddr> = config
        .zonas
        .iter()
        .flat_map(|z| z.estaciones.iter().map(|e| (e.id.clone(), e.addr)))
        .collect();

    // Recovery: leer WAL, reconstruir estado de transacciones y tomar acciones.
    //   - COMMITTED sin FINISHED → reenviar Commit a la estación.
    //   - PREPARED sin COMMIT    → escribir ABORT en log y enviar Abort (best-effort).
    realizar_recovery(log_path, &estacion_addr);

    // Mapa estacion_id → zona_id para filtrar ConsultarTransaccionesActivas.
    let estacion_zona: HashMap<EstacionId, String> = config
        .zonas
        .iter()
        .flat_map(|z| {
            z.estaciones
                .iter()
                .map(|e| (e.id.clone(), z.zona_id.clone()))
        })
        .collect();

    let pagos_addr = config.pagos.addr;
    let system = actix::System::new();

    system.block_on(async move {
        let log_actor = LogActor::new(PathBuf::from(log_path)).start();
        let actor =
            PagosCoordinadorActor::new(log_actor, log_path, estacion_zona, estacion_addr).start();

        println!("[pagos] Arrancando en {}", pagos_addr);
        std::thread::spawn(move || TcpServer::new(pagos_addr, actor).run());
    });

    system.run().unwrap();
}
