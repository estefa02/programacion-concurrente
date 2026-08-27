use crate::mensajes::{ComandoObtenerEstado, ComandoUsuario, EstadoUsuario, RespuestaUsuario};
use crate::usuario_actor::UsuarioActor;
use actix::Addr;
use common::estacion_id::EstacionId;
use common::slot_id::SlotId;
use std::io::{self, Write};
use std::sync::mpsc::Sender;

pub fn imprimir_ayuda() {
    println!("Comandos disponibles:");
    println!("  consultar                        - Ver disponibilidad en estaciones cercanas");
    println!("  alquilar <slot_id>               - Alquilar bici del slot indicado");
    println!("  devolver <estacion_id> <slot_id> - Devolver bici en la estación indicada");
    println!("  mover <lat> <lon>                - Cambiar ubicación");
    println!("  ayuda                            - Mostrar este mensaje");
    println!("  salir                            - Cerrar la aplicación");
}

pub fn start_handler_stdin_loop(addr: Addr<UsuarioActor>, shutdown_tx: Sender<()>) {
    tokio::spawn(async move {
        stdin_loop(addr, shutdown_tx).await;
    });
}

// loop principal que lee comandos del usuario, los parsea y los envía al actor.
// También imprime las respuestas.
async fn stdin_loop(addr: Addr<UsuarioActor>, shutdown_tx: Sender<()>) {
    use tokio::io::AsyncBufReadExt;
    let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();

    loop {
        let estado = match obtener_estado(&addr).await {
            Some(estado) => estado,
            None => break,
        };
        println!();
        imprimir_estado(&estado);

        let line = match lines.next_line().await {
            Ok(Some(l)) => l.trim().to_string(),
            _ => break,
        };

        if line.is_empty() {
            continue;
        }

        // 4. Parseo y envío al actor
        if parsear_y_enviar(&line, &addr).await {
            let _ = shutdown_tx.send(());
            break;
        }
    }
}

async fn obtener_estado(addr: &Addr<UsuarioActor>) -> Option<EstadoUsuario> {
    match addr.send(ComandoObtenerEstado).await {
        Ok(estado) => Some(estado),
        Err(e) => {
            println!("Error al obtener estado: {}", e);
            None
        }
    }
}

// Imprime el estado actual del usuario. (ubicación y bici en uso)
fn imprimir_estado(estado: &EstadoUsuario) {
    let bici = estado
        .bici_en_uso
        .as_ref()
        .map(|b| b.to_string())
        .unwrap_or_default();

    if bici.is_empty() {
        print!(
            "[({:.4}, {:.4})]\n> ",
            estado.ubicacion.0, estado.ubicacion.1
        );
    } else {
        print!(
            "[({:.4}, {:.4}) | {}]\n> ",
            estado.ubicacion.0, estado.ubicacion.1, bici
        );
    }

    io::stdout().flush().unwrap();
}
fn imprimir_respuesta(resp: RespuestaUsuario) {
    match resp {
        RespuestaUsuario::RespuestaConsulta { vista_zona } => {
            println!("=== Disponibilidad de la zona ===");

            for (id, resumen) in vista_zona {
                println!(
                    "  Estación {:?}: {} bicis disponibles, {} slots libres",
                    id, resumen.bicis_disponibles, resumen.slots_libres
                );
            }
        }

        RespuestaUsuario::RespuestaConsultaCache { vista_zona } => {
            println!("Sin conexión. Último estado conocido:");

            for (id, resumen) in vista_zona {
                println!(
                    "  Estación {:?}: {} bicis, {} slots libres",
                    id, resumen.bicis_disponibles, resumen.slots_libres
                );
            }
        }

        RespuestaUsuario::RespuestaAlquiler { bici_id } => {
            println!("✓ Alquiler exitoso. Bici: {}", bici_id);
        }

        RespuestaUsuario::RespuestaDevolucion { monto } => {
            println!("✓ Devolución exitosa. Monto cobrado: ${:.2}", monto);
        }

        RespuestaUsuario::RespuestaMover { lat, lon } => {
            println!("→ Ubicación actualizada: ({}, {})", lat, lon);
        }

        RespuestaUsuario::Error(msg) => {
            println!("{}", msg);
        }
    }

    println!();
}

async fn parsear_y_enviar(line: &str, addr: &Addr<UsuarioActor>) -> bool {
    let parametros: Vec<&str> = line.splitn(3, ' ').collect();

    match parametros[0] {
        "consultar" => match addr.send(ComandoUsuario::Consultar).await {
            Ok(resp) => imprimir_respuesta(resp),
            Err(e) => println!("Error: {}", e),
        },

        "alquilar" => {
            if parametros.len() < 2 {
                println!("Uso: alquilar <slot_id>");
                return false;
            }

            match parametros[1].parse::<u32>() {
                Ok(n) => {
                    match addr
                        .send(ComandoUsuario::Alquilar { slot_id: SlotId(n) })
                        .await
                    {
                        Ok(resp) => imprimir_respuesta(resp),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                Err(_) => {
                    println!("Error: slot_id debe ser un número entero positivo");
                }
            }
        }

        "devolver" => {
            if parametros.len() < 3 {
                println!("Uso: devolver <estacion_id> <slot_id>");
                return false;
            }

            let estacion_id = match parametros[1].parse::<u32>() {
                Ok(n) => EstacionId(n),
                Err(_) => {
                    println!("Error: estacion_id debe ser un número entero positivo");
                    return false;
                }
            };

            match parametros[2].parse::<u32>() {
                Ok(n) => {
                    match addr
                        .send(ComandoUsuario::Devolver {
                            estacion_id,
                            slot_id: SlotId(n),
                        })
                        .await
                    {
                        Ok(resp) => imprimir_respuesta(resp),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                Err(_) => {
                    println!("Error: slot_id debe ser un número entero positivo");
                    println!();
                }
            }
        }

        "mover" => {
            if parametros.len() < 3 {
                println!("Uso: mover <lat> <lon>");
                return false;
            }

            match (parametros[1].parse::<f64>(), parametros[2].parse::<f64>()) {
                (Ok(lat), Ok(lon)) => match addr.send(ComandoUsuario::Mover { lat, lon }).await {
                    Ok(resp) => imprimir_respuesta(resp),
                    Err(e) => println!("Error: {}", e),
                },

                _ => {
                    println!("Error: lat y lon deben ser números decimales");
                }
            }
        }

        "ayuda" | "help" => {
            imprimir_ayuda();
        }

        "salir" | "exit" | "quit" => {
            println!("Cerrando aplicación...");
            return true;
        }

        otro => {
            println!(
                "Comando desconocido: '{}'. Escribí 'ayuda' para ver los comandos disponibles.",
                otro
            );
        }
    }

    false
}
