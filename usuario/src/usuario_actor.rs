use actix::{Actor, Context};
use common::mensajes_usuario::{MensajeAUsuario, MensajeDeUsuario};
use common::tarjeta::Tarjeta;
use common::usuario_id::UsuarioId;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

use crate::alquiler_activo::AlquilerActivo;
use crate::estacion_cache::EstacionCache;

pub struct UsuarioActor {
    pub id: UsuarioId,
    pub ubicacion: (f64, f64),
    pub tarjeta: Tarjeta,
    pub bici_en_uso: Option<AlquilerActivo>,
    pub cache_estaciones: Vec<EstacionCache>,
}

impl Actor for UsuarioActor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[usuario {:?}] Actor iniciado", self.id);
    }
}

impl UsuarioActor {
    pub(crate) fn estacion_mas_cercana(&self) -> Option<&EstacionCache> {
        self.cache_estaciones.iter().min_by(|a, b| {
            let da = distancia(self.ubicacion, a.ubicacion);
            let db = distancia(self.ubicacion, b.ubicacion);
            da.partial_cmp(&db).unwrap()
        })
    }

    pub(crate) fn guardar_cache(&self) {
        if let Ok(json) = serde_json::to_string_pretty(&self.cache_estaciones) {
            let _ = std::fs::write("cache_estaciones.json", json);
        }
    }

    pub(crate) fn enviar_y_recibir(
        &self,
        addr: std::net::SocketAddr,
        msg: &MensajeDeUsuario,
    ) -> Option<MensajeAUsuario> {
        let mut stream = match TcpStream::connect(addr) {
            Ok(s) => s,
            Err(e) => {
                println!("Error al conectar con estación {}: {}", addr, e);
                return None;
            }
        };

        let mut json = serde_json::to_string(msg).unwrap();
        json.push('\n');
        if let Err(e) = stream.write_all(json.as_bytes()) {
            println!("Error al enviar mensaje: {}", e);
            return None;
        }

        let mut reader = BufReader::new(&stream);
        let mut respuesta = String::new();
        if let Err(e) = reader.read_line(&mut respuesta) {
            println!("Error al leer respuesta: {}", e);
            return None;
        }

        match serde_json::from_str::<MensajeAUsuario>(&respuesta) {
            Ok(msg) => Some(msg),
            Err(e) => {
                println!("Error al deserializar respuesta: {}", e);
                None
            }
        }
    }
}

fn distancia(a: (f64, f64), b: (f64, f64)) -> f64 {
    ((a.0 - b.0).powi(2) + (a.1 - b.1).powi(2)).sqrt()
}
