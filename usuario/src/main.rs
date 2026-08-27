use actix::Actor;
use common::config::cargar_config;
use common::tarjeta::Tarjeta;
use common::usuario_id::UsuarioId;

mod alquiler_activo;
mod cli;
mod estacion_cache;
mod handlers;
mod mensajes;
mod usuario_actor;

use estacion_cache::EstacionCache;
use usuario_actor::UsuarioActor;

fn main() {
    let config = cargar_config("config/topologia.json").expect("No se pudo leer topologia.json");

    let cache_estaciones: Vec<EstacionCache> = std::fs::read_to_string("cache_estaciones.json")
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| {
            config
                .zonas
                .iter()
                .flat_map(|zona| {
                    zona.estaciones.iter().map(|e| EstacionCache {
                        estacion_id: e.id.clone(),
                        addr: e.addr,
                        ubicacion: e.ubicacion,
                        bicis_disponibles: 0,
                        slots_libres: 0,
                        ultimo_update: std::time::SystemTime::UNIX_EPOCH,
                    })
                })
                .collect()
        });

    let system = actix::System::new();

    system.block_on(async move {
        let actor = UsuarioActor {
            id: UsuarioId("Usuario1".to_string()),
            ubicacion: (-34.5795, -58.4220),
            tarjeta: Tarjeta {
                numero: "4242424242424242".to_string(),
                limite: 5000.0,
            },
            bici_en_uso: None,
            cache_estaciones,
        };

        let addr = actor.start();

        cli::imprimir_ayuda();
        println!();

        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel::<()>();
        cli::start_handler_stdin_loop(addr, shutdown_tx);

        actix::spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _ = shutdown_rx.recv();
            })
            .await
            .ok();
            actix::System::current().stop();
        });
    });

    system.run().unwrap();
}
