<div align="center">

# Strata

**Una base de datos clave-valor distribuida, escrita en Rust desde cero: un motor LSM-tree con su propio
write-ahead log, consenso Raft entre 3 a 5 nodos y un protocolo binario propio.**

Cada escritura se confirma solo cuando la mayoría del clúster la tiene en disco, las lecturas son linealizables sin
pasar por el log, y los nodos entran y salen del clúster sin detenerlo. Un simulador determinista corre el código real
bajo caídas, particiones y pérdida de mensajes, y un verificador de linealizabilidad revisa cada historia.

[![CI](https://github.com/IrvinSegura/Strata/actions/workflows/ci.yml/badge.svg)](https://github.com/IrvinSegura/Strata/actions/workflows/ci.yml)
![Rust 1.89+](https://img.shields.io/badge/Rust-1.89%2B-CE422B?logo=rust&logoColor=white)
![Raft](https://img.shields.io/badge/consenso-Raft-2C6E49)
![LSM-tree](https://img.shields.io/badge/almacenamiento-LSM--tree-5A4FCF)
![tokio](https://img.shields.io/badge/red-tokio-0B1220)
![TLS](https://img.shields.io/badge/TLS-rustls-3FB950)
![Prometheus](https://img.shields.io/badge/m%C3%A9tricas-Prometheus-E6522C?logo=prometheus&logoColor=white)
![Simulación](https://img.shields.io/badge/pruebas-simulaci%C3%B3n%20determinista-8957E5)
![unsafe prohibido](https://img.shields.io/badge/unsafe-prohibido-0B1220)
[![Licencia](https://img.shields.io/badge/licencia-MIT%20o%20Apache--2.0-green)](#licencia)

[En acción](#strata-en-acción) ·
[Funcionalidades](#funcionalidades) ·
[Inicio rápido](#inicio-rápido) ·
[Garantías](#garantías) ·
[Rendimiento](#rendimiento) ·
[Arquitectura](#arquitectura) ·
[Pruebas](#pruebas)

<br>

<img src="docs/images/cluster.svg" alt="strata-cli contra un clúster de tres nodos: cuatro escrituras confirmadas, una lectura enviada a un seguidor que llega al líder, un scan por prefijo que lista user:1 a user:3 y el estado del líder con su término, los miembros, los índices del log y los contadores de la caché" width="100%">

<sub><code>strata-cli</code> contra un clúster de tres nodos en una sola máquina: la lectura enviada a un seguidor llega
sola al líder, <code>scan</code> recorre las claves en orden y <code>status</code> muestra el rol, el término, los miembros y
los índices del log.</sub>

</div>

---

## Tabla de contenido

- [Resumen](#resumen)
- [Strata en acción](#strata-en-acción)
- [Funcionalidades](#funcionalidades)
- [Inicio rápido](#inicio-rápido)
  - [Un clúster de tres nodos](#un-clúster-de-tres-nodos)
  - [Agregar y quitar nodos](#agregar-y-quitar-nodos)
  - [Con Docker](#con-docker)
- [Comandos](#comandos)
- [Seguridad](#seguridad)
- [Ejecutar en producción](#ejecutar-en-producción)
  - [Métricas y salud](#métricas-y-salud)
  - [Respaldos en caliente](#respaldos-en-caliente)
- [Garantías](#garantías)
- [Rendimiento](#rendimiento)
- [Stack tecnológico](#stack-tecnológico)
- [Arquitectura](#arquitectura)
  - [Vida de una escritura](#vida-de-una-escritura)
  - [Crates](#crates)
  - [El motor de almacenamiento](#el-motor-de-almacenamiento)
  - [El protocolo](#el-protocolo)
  - [Raft](#raft)
  - [Archivos en disco](#archivos-en-disco)
- [Decisiones técnicas](#decisiones-técnicas)
- [Pruebas](#pruebas)
  - [Simulación determinista](#simulación-determinista)
  - [Caos con procesos reales](#caos-con-procesos-reales)
- [Desarrollo](#desarrollo)
- [Hoja de ruta](#hoja-de-ruta)
- [Licencia](#licencia)

## Resumen

| | |
|---|---|
| **Problema** | Guardar datos en varias máquinas para que sobrevivan a la caída de una de ellas es fácil de describir y difícil de hacer bien: una escritura confirmada no puede perderse, dos nodos no pueden creerse líderes a la vez, una lectura no puede devolver un valor viejo y una partición de red no puede dejar dos versiones de la verdad. |
| **Solución** | Un motor LSM-tree con write-ahead log y *group commit* en cada nodo, replicado con Raft: elección de líder con *pre-vote* y *check-quorum*, lecturas con `ReadIndex`, snapshots para los nodos atrasados y cambios de membresía de un nodo a la vez. Todo escrito a mano, sin `unsafe`, y probado con un simulador que reproduce cualquier falla desde su semilla. |
| **Para quién** | Quien quiera ver por dentro cómo funciona una base de datos distribuida de verdad, o necesite un almacén clave-valor pequeño, replicado y fácil de operar: un binario, un directorio de datos y variables de entorno. |
| **Cómo se usa** | `strata` levanta un nodo, solo o como miembro de un clúster; `strata-cli` lee, escribe, recorre claves y administra el clúster; `/metrics` alimenta Prometheus. Se instala con Docker, con la unidad de systemd incluida o compilando con Cargo. |

> [!NOTE]
> **Estado: completo.** Las 14 fases de la [hoja de ruta](#hoja-de-ruta) están terminadas: motor de almacenamiento,
> servidor, Raft, snapshots, simulación, benchmarks, *group commit*, scans, cambios de membresía, TLS y autenticación,
> métricas, caché de bloques con compresión, respaldos en caliente y empaquetado.

> [!TIP]
> Para probarlo sin instalar Rust: `docker build -t strata .`, `docker run -d --name strata -p 7379:7379 -p 9100:9100 strata`
> y `docker exec strata strata-cli put hola mundo` ([Con Docker](#con-docker)).

## Strata en acción

Todas las imágenes salen de ejecuciones reales: [`scripts/capture_screenshots.sh`](scripts/capture_screenshots.sh) levanta
los nodos en la máquina, corre cada comando y guarda su salida tal cual.

### Un nodo se une y otro sale

Un nodo nuevo arranca con `--join`: no vota ni se postula hasta que el líder lo agrega. Al agregarlo recibe el log, o un
snapshot si el líder ya compactó lo que le falta, y queda al día; después, otro miembro sale del clúster sin detenerlo.

<img src="docs/images/membership.svg" alt="El nodo 4 arranca con --join; member list muestra los nodos 1 a 3; member add 4 lo agrega; un scan contra el nodo 4 ya muestra sus cuatro claves; member remove 3 quita al nodo 3 y member list muestra 1, 2 y 4; el log del nodo 4 dice que abrió su log sin miembros y que se conectó al nodo 1" width="100%">

<p align="center"><sub><b>Un cambio a la vez.</b> El nodo 4 abre su log sin miembros (<code>members=0</code>), se conecta al líder
en cuanto este le escribe y en menos de un segundo tiene los mismos datos que el resto.</sub></p>

### Seguro por defecto en producción

Con `--tls-cert` y `--tls-key`, cada conexión, de clientes y entre nodos, usa TLS; con un token de acceso, ningún cliente
pasa del `ping` sin presentarlo. Entre nodos, cada conexión prueba con HMAC-SHA256 que conoce el secreto del clúster.

<img src="docs/images/security.svg" alt="Un servidor con TLS y token: un cliente sin TLS recibe que el servidor espera TLS; con la autoridad certificadora pero sin token recibe unauthenticated; con STRATA_TOKEN escribe y lee user:1" width="100%">

### Operarlo

<table>
  <tr>
    <td width="50%" valign="top">
      <img src="docs/images/observability.svg" alt="curl a /health responde ok; /metrics muestra las peticiones por tipo, la caché de bloques y el estado de Raft: rol de líder, término, índices de commit, aplicado y último, snapshot, tres miembros y sin falla">
      <p><b>Métricas y salud.</b> <code>/metrics</code> en formato de Prometheus: peticiones, errores y tiempo por tipo, conexiones, caché de bloques, SSTables por nivel y el estado de Raft. <code>/health</code> responde <code>503</code> si el nodo falló.</p>
    </td>
    <td width="50%" valign="top">
      <img src="docs/images/backup.svg" alt="strata-cli checkpoint escribe un respaldo; ls muestra su MANIFEST y su SSTable; una copia del respaldo se levanta como servidor independiente y un scan devuelve las cuatro claves">
      <p><b>Respaldos en caliente.</b> <code>strata-cli checkpoint</code> escribe una copia consistente de la base sin detener las escrituras, con hard links cuando se puede; la copia se abre como cualquier base.</p>
    </td>
  </tr>
</table>

### Las garantías, probadas

Un simulador corre el código real de cada nodo (Raft, sus archivos, el LSM-tree y los snapshots) sobre una red y un
reloj simulados, con caídas, particiones, pausas, tormentas de red y cambios de membresía, y revisa que la historia de
operaciones sea linealizable. Cada caída es un corte de luz: el nodo pierde todo lo que escribió y no sincronizó. Cada
semilla reproduce exactamente la misma ejecución.

Una prueba de caos hace lo mismo con los binarios reales: tres procesos `strata` en la misma máquina, clientes por TCP y
un *nemesis* que los mata con `kill -9` (a veces a la mayoría o a todos a la vez) y los congela con `SIGSTOP`.

<img src="docs/images/simulation.svg" alt="strata-sim con ocho semillas: todas ok, cada una con miles de eventos y operaciones, líderes, caídas, particiones, pausas, tormentas, nodos agregados y quitados, snapshots tomados e instalados y la huella de la ejecución" width="100%">

<img src="docs/images/tests.svg" alt="Las once pruebas del clúster sobre TCP real pasan: replicación, redirecciones, membresías distintas rechazadas, TLS con secreto compartido, un nodo que se une y otro que sale, snapshots, reinicios, un líder sin mayoría y un nuevo líder que conserva las escrituras" width="100%">

<p align="center"><sub><b>Clústeres reales en cada build.</b> Además de la simulación, cada prueba de
<code>tests/cluster.rs</code> levanta tres o cuatro nodos sobre TCP en la misma máquina.</sub></p>

## Funcionalidades

- **Motor LSM-tree propio.** Write-ahead log con CRC32, memtable, SSTables en bloques de 4 KiB con índice y filtro de
  Bloom, y compactación por niveles en segundo plano. Un *torn write* al final del log se corta y se guarda aparte; un
  daño que una caída no explica se reporta como corrupción y nunca se "repara".
- **Group commit.** Las escrituras concurrentes se agrupan en una sola escritura al log y un solo `fdatasync`: con 16
  conexiones, un nodo solo pasa de 611 a 7 892 peticiones por segundo con durabilidad completa.
- **Caché de bloques y compresión.** Una caché LRU de bloques de SSTable (8 MiB por defecto) y compresión LZ4 de cada
  bloque, guardada solo cuando ahorra al menos un octavo. Las tablas del formato anterior se siguen leyendo.
- **Compare-and-set.** `cas` escribe o borra una clave solo si tiene el valor esperado (o si no existe), en un paso
  atómico; si no, no escribe nada y devuelve lo que la clave tiene. En un clúster se decide al aplicar la entrada del log,
  así que todos los nodos deciden lo mismo.
- **Scans en orden.** `scan` recorre un rango o un prefijo en páginas de hasta 10 000 pares y unos 4 MiB, con la clave
  donde continúa la siguiente página; en un clúster pasa por la misma barrera que una lectura.
- **Consenso Raft.** Elección con *pre-vote* y *check-quorum*, replicación en lotes con *pipelining*, lecturas
  linealizables con `ReadIndex`, redirección al líder y respuesta `Indeterminate` cuando un líder pierde el mando antes de
  confirmar una escritura.
- **Snapshots.** Cada 100 000 entradas cada nodo escribe un snapshot de su base en segundo plano y compacta el log; un
  seguidor atrasado lo recibe en trozos de 1 MiB que se reanudan si la transferencia se corta.
- **Cambios de membresía en línea.** `member add` y `member remove`, un nodo a la vez como en la tesis de Raft: la nueva
  configuración rige desde que se agrega al log, el líder que se quita a sí mismo deja el mando al confirmarse, y un nodo
  nuevo espera sin postularse hasta que lo agregan.
- **Seguridad.** TLS con rustls para clientes y nodos, token de acceso comparado en tiempo constante, y un *handshake*
  entre nodos con nonces y HMAC-SHA256 sobre el secreto del clúster, que nunca viaja.
- **Observabilidad.** `/metrics` para Prometheus, `/health` para el balanceador y `strata-cli status` con el rol, el
  término, los miembros, los índices del log, las conexiones y la caché.
- **Respaldos en caliente.** `checkpoint` escribe una copia consistente con hard links, o copias si el destino está en otro
  sistema de archivos, sin detener las escrituras más que lo que tarda en vaciar la memtable.
- **Listo para desplegar.** Imagen de Docker de dos etapas, unidad de systemd endurecida, configuración por variables de
  entorno y un workflow que publica binarios para Linux y macOS y la imagen en GHCR con cada tag.

## Inicio rápido

Requiere Rust 1.89 o posterior (el `rust-toolchain.toml` elige el estable) y Linux o macOS; en Windows, WSL2.

```bash
cargo build --release
export PATH="$PWD/target/release:$PATH"

strata --data-dir ./data &                 # escucha en 127.0.0.1:7379
strata-cli put user:1 Ada
strata-cli get user:1
echo -n "desde stdin" | strata-cli put nota
strata-cli scan --prefix user:
strata-cli status
```

`get` imprime el valor byte por byte y termina con código 1 si la clave no existe; cualquier error termina con código 2.
`scan` imprime un par por línea, separado por un tabulador, y escribe como `\xNN` los bytes que no son ASCII imprimible,
para que cada línea sea exactamente un par.

### Un clúster de tres nodos

```bash
CLUSTER=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
strata --data-dir ./n1 --node-id 1 --cluster $CLUSTER &
strata --data-dir ./n2 --node-id 2 --cluster $CLUSTER &
strata --data-dir ./n3 --node-id 3 --cluster $CLUSTER &

export STRATA_ADDR=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
strata-cli put user:1 Ada        # el cliente encuentra al líder
strata-cli member list
```

Cada nodo escucha en su dirección de `--cluster`, para clientes y para los otros nodos. Un seguidor responde `NotLeader`
con la dirección del líder y `strata-cli` sigue la redirección; con varias direcciones, reintenta mientras hay una
elección en curso. `--cluster` solo se lee la primera vez: desde entonces la membresía vive en el log.

### Agregar y quitar nodos

```bash
strata --data-dir ./n4 --node-id 4 --join --advertise 127.0.0.1:7004 &
strata-cli member add 4 127.0.0.1:7004    # el líder lo agrega; recibe el log o un snapshot
strata-cli member remove 2                # después se puede apagar el nodo 2
```

Un cambio a la vez: mientras uno no se confirma, el siguiente responde `Unavailable` y se puede reintentar. Agregar un
nodo a un clúster de dos exige que el nuevo esté arriba, porque la mayoría de tres son dos.

### Con Docker

```bash
docker build -t strata .
docker run -d --name strata -p 7379:7379 -p 9100:9100 -v strata-data:/var/lib/strata strata
docker exec strata strata-cli put user:1 Ada
curl -s localhost:9100/metrics | grep strata_requests_total
```

La imagen corre como usuario sin privilegios, guarda los datos en `/var/lib/strata` y los respaldos en
`/var/lib/strata-backups`, y acepta las mismas opciones y variables `STRATA_*` que el binario.

## Comandos

### `strata`

| Opción | Variable | Para qué |
|---|---|---|
| `--data-dir` | `STRATA_DATA_DIR` | Directorio de la base; un miembro guarda `kv/` y `raft/` dentro |
| `--listen` | `STRATA_LISTEN` | Dirección donde escucha (`127.0.0.1:7379`, o la suya en `--cluster`) |
| `--durability sync\|buffered` | | `sync` confirma tras `fdatasync`; `buffered` puede perder lo último ante un corte de luz |
| `--node-id`, `--cluster` | `STRATA_NODE_ID`, `STRATA_CLUSTER` | Miembro de un clúster: su id y la lista inicial `id=host:puerto,...` |
| `--join`, `--advertise` | `STRATA_JOIN`, `STRATA_ADVERTISE` | Nodo nuevo que espera a que lo agreguen, y la dirección donde lo encuentran |
| `--cluster-secret` | `STRATA_CLUSTER_SECRET` | Secreto que los nodos prueban conocer al conectarse entre sí |
| `--auth-token` | `STRATA_AUTH_TOKEN` | Token que los clientes presentan antes de cualquier petición salvo `ping` |
| `--tls-cert`, `--tls-key`, `--tls-ca` | `STRATA_TLS_*` | TLS para clientes y nodos; la CA verifica a los otros nodos |
| `--backup-dir` | `STRATA_BACKUP_DIR` | Dónde escribe `checkpoint`; sin ella los respaldos se rechazan |
| `--metrics-listen` | `STRATA_METRICS_LISTEN` | Dirección HTTP de `/metrics` y `/health` |
| `--block-cache-mb`, `--no-compression` | | Tamaño de la caché de bloques (8 MiB) y compresión LZ4 de las SSTables |
| `--max-connections`, `--idle-timeout` | | Conexiones a la vez (1024) y segundos de inactividad antes de cerrar (300) |
| `--raft-tick`, `--snapshot-entries` | | Milisegundos por tick de Raft (100) y entradas entre snapshots (100 000) |

`RUST_LOG` cambia el nivel de los logs, que van a stderr. SIGINT o SIGTERM dejan de aceptar conexiones, terminan las
peticiones en curso y cierran la base antes de salir.

### `strata-cli`

| Comando | Qué hace |
|---|---|
| `ping` | Comprueba que el servidor responde e imprime el tiempo de ida y vuelta |
| `get CLAVE` | Imprime el valor; código 1 si no existe |
| `put CLAVE [VALOR]` | Guarda el valor, o lo lee de stdin |
| `delete CLAVE` | Borra la clave; borrar una que no existe no es un error |
| `cas CLAVE [VALOR] (--expect V \| --absent) [--delete]` | Escribe VALOR (o borra con `--delete`) solo si la clave tiene `V` (o no existe con `--absent`); si no, imprime lo que tiene y sale con código 1 |
| `scan [--start A] [--end B] [--prefix P] [--limit N] [--keys-only]` | Recorre las claves en orden |
| `status` | El estado del servidor, campo por campo |
| `member list \| add ID DIRECCIÓN \| remove ID` | Lista, agrega o quita miembros; los cambios van al líder |
| `checkpoint NOMBRE` | Escribe un respaldo en el directorio de respaldos del servidor |

Opciones globales: `--addr` (`STRATA_ADDR`, varias separadas por coma), `--timeout`, `--tls-ca` (`STRATA_TLS_CA`) y
`--token` (`STRATA_TOKEN`).

## Seguridad

| Capa | Cómo |
|---|---|
| **Clientes** | Con `--tls-cert` y `--tls-key`, toda conexión empieza con TLS (rustls, sin OpenSSL). El nombre que se verifica es el host de la dirección, así que el certificado debe listarlo como *subject alternative name* (DNS o IP). |
| **Autenticación** | Con `--auth-token`, toda petición salvo `ping` responde `Unauthenticated` hasta recibir el token. Se compara contra un HMAC con clave aleatoria, en tiempo constante; un token equivocado cierra la conexión, así que cada intento cuesta un *handshake*. |
| **Entre nodos** | Cada conexión entre nodos intercambia nonces y prueba con HMAC-SHA256, etiquetado por lado, que conoce `--cluster-secret`, sin enviarlo; un *handshake* grabado no sirve dos veces. Con TLS, los nodos también se conectan entre sí con TLS y verifican el certificado contra `--tls-ca`. |
| **Archivos** | El directorio y sus archivos se crean legibles solo por su dueño, los archivos que son symlinks se rechazan y un lock del sistema operativo impide que dos procesos abran la misma base. |

Los secretos van mejor en variables de entorno o en el `EnvironmentFile` de systemd que en la línea de comandos, donde los
ve cualquier usuario con `ps`.

## Ejecutar en producción

[`packaging/strata.service`](packaging/strata.service) es una unidad de systemd endurecida (`ProtectSystem=strict`,
`NoNewPrivileges`, `MemoryDenyWriteExecute`, sin acceso a `/home`), con los directorios de datos y respaldos como
`StateDirectory`, y [`packaging/strata.env`](packaging/strata.env) es un ejemplo de su configuración, con los casos de
nodo solo, miembro, nodo que se une, TLS y token:

```bash
sudo useradd --system --home-dir /var/lib/strata --shell /usr/sbin/nologin strata
sudo install -m 0755 target/release/strata target/release/strata-cli /usr/local/bin/
sudo install -m 0644 packaging/strata.service /etc/systemd/system/
sudo install -D -m 0640 -g strata packaging/strata.env /etc/strata/strata.env
sudo systemctl daemon-reload && sudo systemctl enable --now strata
```

Con cada tag `v*`, [`release.yml`](.github/workflows/release.yml) compila los binarios para Linux x86_64 y ARM64 y macOS
ARM64, los publica en un release de GitHub con su SHA-256 y sube la imagen multiplataforma a
`ghcr.io/irvinsegura/strata`.

### Métricas y salud

`--metrics-listen` sirve, en HTTP plano:

| Métrica | Tipo | Qué mide |
|---|---|---|
| `strata_requests_total{op}`, `strata_request_errors_total{op}` | counter | Peticiones y errores por tipo: `get`, `put`, `delete`, `scan`, `admin` |
| `strata_request_seconds_total{op}` | counter | Tiempo dedicado a responder, por tipo |
| `strata_connections_total`, `strata_connections_open` | counter, gauge | Conexiones aceptadas y abiertas |
| `strata_auth_failures_total` | counter | Tokens equivocados |
| `strata_block_cache_{hits,misses}_total`, `strata_block_cache_bytes` | counter, gauge | La caché de bloques |
| `strata_sstables{level}` | gauge | SSTables por nivel |
| `strata_raft_role{role}`, `strata_raft_term` | gauge | Rol y término del nodo |
| `strata_raft_{commit,applied,last,snapshot}_index` | gauge | Los índices del log |
| `strata_raft_members`, `strata_raft_failed` | gauge | Miembros que ve el nodo, y si falló |

`/health` responde `200 ok` mientras el nodo corre y `503` si su hilo de Raft falló (por ejemplo, un disco lleno): entonces
responde `Unavailable` a todo hasta que se reinicia.

### Respaldos en caliente

`strata-cli checkpoint nombre` escribe en `--backup-dir/nombre` una copia consistente de la base: espera a que la memtable
llegue a una SSTable, toma la lista de tablas vivas y las enlaza con hard links (o las copia, si el destino está en otro
sistema de archivos), con un manifiesto propio. La copia contiene toda escritura confirmada antes de la petición y se abre
como cualquier base de un nodo solo. En un clúster, cada miembro respalda su propia base; para restaurar un clúster, se
levanta un nodo con la copia y los demás se unen con `--join`.

## Garantías

- **Durabilidad.** Con `--durability sync` (por defecto), `put` y `delete` responden solo después de `fdatasync`. En un
  clúster, la escritura además está en el log sincronizado de la mayoría antes de confirmarse. Con `buffered`, un corte
  de luz que alcance a la mayoría puede perder escrituras confirmadas; la simulación lo muestra con `--unsafe-no-sync`.
- **Linealizabilidad.** Las escrituras se aplican en el orden del log; una lectura confirma con una ronda de heartbeats que
  el líder sigue siéndolo y espera a que su base aplique hasta el índice de commit que registró.
- **Compare-and-set atómico.** Ninguna escritura se cuela entre la comparación y la escritura: en un nodo solo, un
  `cas` excluye a las demás escrituras; en un clúster, se decide al aplicar su entrada, contra la base y las entradas
  anteriores del mismo lote.
- **Reaplicación exacta tras una caída.** Cada lote que se aplica a la base guarda en el mismo lote atómico el índice y el
  término de su última entrada, bajo una clave reservada del servidor (`\xff\x00strata/applied`, que los clientes no
  pueden leer ni escribir y los scans omiten). Al reiniciar, el log se aplica desde ahí: ni una entrada de más, que un
  `cas` repetido sobre valores más nuevos decidiría distinto.
- **Sin escrituras fantasma.** Si un líder pierde el mando antes de confirmar, la escritura responde `Indeterminate`: puede
  haberse aplicado o no, y el cliente lo averigua leyendo.
- **Recuperación de caídas.** Cada registro del WAL y del log de Raft lleva CRC32. Al abrir, un registro final cortado o una
  cola de ceros se recorta y los bytes no nulos se guardan como `<log>.discarded-<offset>`; un daño seguido de registros
  válidos es corrupción y el log no se toca.
- **Escrituras atómicas en disco.** SSTables, manifiestos, snapshots y el archivo `BOOTSTRAP` se escriben, sincronizan y
  renombran, con su directorio sincronizado, antes de que algo los referencie; los archivos viejos se borran solo cuando un
  manifiesto sincronizado ya no los necesita.
- **Fallas de escritura.** Un `write` o `fsync` fallido se deshace truncando el log al último registro confirmado, porque
  Linux puede haber descartado ya las páginas sucias; un flush o compactación fallidos detienen las escrituras (las
  lecturas siguen) hasta reabrir, sin perder nada confirmado.
- **Membresía segura.** Un cambio a la vez, aplicado desde que entra al log; un líder nuevo confirma primero una entrada de
  su término antes de aceptar otro cambio, como corrige la errata de la tesis de Raft.

## Rendimiento

AMD Ryzen 5 7535HS (6 núcleos, 12 hilos), WSL2, ext4 sobre NVMe, donde un `fdatasync` tarda unos 1,7 ms. Clientes y
servidores comparten la máquina; 16 conexiones, mitad lecturas, 10 000 claves, valores de 100 bytes, 10 segundos.

| Configuración | Peticiones/s | Lectura p50 | Lectura p99 | Escritura p50 | Escritura p99 |
|---|---:|---:|---:|---:|---:|
| Nodo solo, sync | 7 892 | 227 µs | 698 µs | 3,73 ms | 5,65 ms |
| Nodo solo, buffered | 21 240 | 318 µs | 4,41 ms | 339 µs | 4,37 ms |
| Clúster de 3, sync | 1 279 | 11,8 ms | 21,8 ms | 12,0 ms | 21,4 ms |
| Clúster de 3, buffered | 29 029 | 592 µs | 1,14 ms | 468 µs | 874 µs |

| Micro-benchmark | Tiempo |
|---|---:|
| `get` de una clave en la memtable | 181 ns |
| `get` de una clave en una SSTable (200 000 claves en 3 niveles) | 1,95 µs |
| `get` de una clave ausente (filtros de Bloom) | 317 ns |
| `put` buffered de 100 bytes | 3,4 µs |
| `write_batch` de 1000 puts, sync | 3,6 ms (280 000 puts/s) |
| Scan completo de 200 000 claves | 29,7 ms (6,7 M claves/s) |
| Commit en Raft de una entrada, 3 nodos en memoria | 826 ns |
| Decodificar un `Put` de 100 bytes | 27 ns |

Lo que muestran:

- **El *group commit* multiplica por 13 un nodo solo con sync.** Antes, cada escritura esperaba su propio `fdatasync`
  (611 peticiones/s y 55,7 ms de p50 al escribir); ahora las que llegan juntas comparten uno.
- **En un clúster domina la red y los tres logs.** Raft cuesta menos de un microsegundo por entrada; cada escritura cruza la
  red y espera el `fsync` del líder y de un seguidor. En WSL2 algunas corridas caen a la cuarta parte por el disco
  virtual; la tabla muestra la corrida típica de cinco.
- **Sin sync, manda el camino de la petición**: decodificar una petición cuesta decenas de nanosegundos.

```bash
cargo run --release -p strata-bench                                   # nodo solo, 16 conexiones
cargo run --release -p strata-bench -- --members 3 --reads 90         # clúster en el mismo proceso
cargo run --release -p strata-bench -- --rate 10000                   # ritmo fijo, sin coordinated omission
cargo bench -p strata-storage                                         # micro-benchmarks con criterion
```

`strata-bench` reporta p50 a p99.9 con un histograma propio (128 cubetas por potencia de dos, error menor a 0,8 %); con
`--rate`, una petición atrasada cuenta desde cuando debía salir, así que las pausas se ven en los percentiles. Usa
`--data-dir` en un disco real: `/tmp` suele estar en memoria y hace gratis el `fdatasync`. El perfil de release conserva
las tablas de líneas, así que [`cargo flamegraph`](https://github.com/flamegraph-rs/flamegraph) apunta a líneas de código.

## Stack tecnológico

| Área | Tecnología |
|---|---|
| Lenguaje | Rust 2024 (MSRV 1.89), `unsafe_code = "forbid"`, clippy *pedantic* sin warnings |
| Red | tokio, protocolo binario propio, tokio-rustls con el proveedor `ring` |
| Almacenamiento | LSM-tree propio: WAL, memtable, SSTables, filtros de Bloom, caché LRU, LZ4 (`lz4_flex`, sin `unsafe`), CRC32 |
| Consenso | Raft propio, como máquina de estados sin I/O |
| Criptografía | `ring` para HMAC-SHA256 y números aleatorios; rustls para TLS 1.2 y 1.3 |
| CLI | clap con variables de entorno |
| Observabilidad | tracing, métricas en formato Prometheus servidas a mano |
| Pruebas | proptest, criterion, rcgen, simulación determinista y verificador de linealizabilidad propios |
| Entrega | Docker multi-etapa, systemd, GitHub Actions (CI, simulación, MSRV y releases), Dependabot |

## Arquitectura

Cada nodo es un proceso: un servidor tokio atiende clientes y nodos en el mismo puerto, un hilo dedicado conduce la réplica
de Raft y la base de datos aplica lo confirmado. La réplica no tiene hilos, reloj ni sockets: el binario la corre con hilos
y TCP, y el simulador con un reloj y una red simulados, el mismo código.

```mermaid
flowchart LR
    C["strata-cli<br/>o cualquier cliente"] -->|"protocolo binario v3<br/>TLS y token opcionales"| SRV
    subgraph N["strata: un nodo"]
        SRV["Servidor tokio<br/>conexiones, auth, scan,<br/>status, checkpoint"] --> NODE["Node<br/>hilo de Raft, lotes,<br/>conexiones a los peers"]
        NODE --> REP["Replica<br/>propone, aplica,<br/>snapshots, membresía"]
        REP --> RAFT["strata-raft<br/>máquina de estados<br/>+ log en segmentos"]
        REP --> DB[("strata-storage<br/>WAL, memtable,<br/>SSTables, caché")]
        SRV -.-> MET["/metrics<br/>/health"]
    end
    NODE <-->|"STRR v2: nonces + HMAC<br/>mensajes de Raft"| P["Otros nodos"]
    P -.->|"InstallSnapshot<br/>en trozos de 1 MiB"| NODE
```

### Vida de una escritura

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente
    participant L as Líder
    participant F as Seguidores
    C->>L: Put user:1 Ada
    L->>L: Agrega al log (un fsync por lote)
    L->>F: AppendEntries
    F->>F: Agregan al log (fsync)
    F-->>L: Éxito
    L->>L: Mayoría: commit, aplica a la base (group commit)
    L-->>C: Ok
    Note over L,F: Si el líder pierde el mando antes del commit,<br/>el cliente recibe Indeterminate
```

### Crates

| Crate | Contenido |
|---|---|
| [`strata-storage`](crates/strata-storage) | El motor: WAL, memtable, SSTables con filtros de Bloom y compresión, caché de bloques, compactación por niveles, *group commit*, scans y checkpoints |
| [`strata-protocol`](crates/strata-protocol) | El protocolo binario: *handshake*, frames, mensajes, cliente asíncrono y TLS |
| [`strata-raft`](crates/strata-raft) | Raft como máquina de estados determinista: elecciones, replicación, `ReadIndex`, snapshots, membresía y su log en disco |
| [`strata-server`](crates/strata-server) | El binario `strata`: servidor tokio, réplica, nodo, conexiones entre nodos y métricas |
| [`strata-cli`](crates/strata-cli) | El cliente de línea de comandos |
| [`strata-fs`](crates/strata-fs) | Las llamadas al sistema de archivos de las que depende la durabilidad, con un gancho que le avisa a la simulación de cada `fsync` |
| [`strata-sim`](crates/strata-sim) | La simulación determinista de un clúster completo y el verificador de linealizabilidad |
| [`strata-bench`](crates/strata-bench) | El generador de carga: rendimiento y percentiles de latencia por la red |

### El motor de almacenamiento

- Una memtable llena (4 MiB) se sella junto con su log y un hilo en segundo plano la escribe como SSTable de nivel 0.
- Las SSTables se parten en bloques de 4 KiB con CRC32, índice en memoria y un filtro de Bloom de 10 bits por clave (1 %
  de falsos positivos): una búsqueda lee como mucho un bloque por tabla que no puede descartar, y la caché evita leerlo
  otra vez.
- Compactación por niveles: el nivel 0 se mezcla con el 1 al tener 4 tablas; cada nivel siguiente guarda diez veces más y
  los niveles 1 a 6 nunca se traslapan. Los tombstones se descartan cuando ningún nivel más profundo puede tener la clave.
- `write_batch` aplica varias escrituras con una escritura al log; los escritores concurrentes se forman en una cola y el
  primero escribe el grupo entero (hasta 4 MiB), con un solo `fsync`, y entrega el resultado a cada uno.
- `scan` y `snapshot` recorren las claves vivas tal como estaban en un instante, mientras siguen las escrituras, los flushes
  y las compactaciones.

### El protocolo

- Una conexión empieza con 5 bytes en cada sentido: `STRA` y la versión (3). El servidor responde a un cliente de la
  versión 2 en su propia versión, así que los clientes anteriores siguen funcionando.
- Después, cada mensaje es un frame: longitud de 4 bytes (17 MiB como máximo), un id de petición que la respuesta repite,
  un tipo y los campos. Las peticiones de una conexión se responden en orden, así que se pueden encadenar.
- Peticiones: `Ping`, `Get`, `Put`, `Delete`, `Scan`, `Status`, `AddMember`, `RemoveMember`, `Checkpoint`, `Auth` y
  `CompareAndSet`. Respuestas: `Ok`, `Value`, `NotFound`, `NotLeader`, `Entries`, `Status`, `Mismatch` y `Error` con un
  código. El formato está en [`message.rs`](crates/strata-protocol/src/message.rs).
- `CompareAndSet` llegó sin cambiar la versión, para que un cliente nuevo siga hablando con un servidor anterior: ese
  servidor la responde con `UnknownRequest`, como a cualquier tipo de petición que no conoce.

### Raft

- [`strata-raft`](crates/strata-raft) no hace I/O: quien lo usa le da ticks, mensajes y propuestas, y envía los mensajes que
  devuelve. Su almacenamiento guarda el término, el voto y las entradas antes de que salga cualquier mensaje que dependa
  de ellos.
- *Pre-vote* evita que un nodo aislado suba el término al volver; *check-quorum* hace que un líder sin mayoría deje el
  mando. Un líder nuevo confirma una entrada vacía de su término antes de servir lecturas.
- La replicación envía lotes de hasta 1 MiB con 64 mensajes en vuelo por seguidor y, ante una discrepancia, una pista que
  salta un término completo de una vez.
- La membresía es la última configuración del log, válida desde que se agrega. Un nodo que no es miembro solo se postula
  mientras su última configuración no está confirmada, y entonces no cuenta su propio voto: así un líder que se quitó a sí
  mismo y perdió el mando a medio cambio no deja al clúster sin líder (un caso que encontró la prueba con propiedades).
- Los snapshots guardan la membresía junto con los datos (formato v2, que también lee el v1), así que un nodo nuevo la
  aprende del snapshot que le envía el líder.

### Archivos en disco

| Archivo | Contenido |
|---|---|
| `000123.log` | Write-ahead log; los anteriores esperan un flush |
| `000124.sst` | SSTable (formato `STRATA02`, con bloques comprimidos; lee también `STRATA01`) |
| `MANIFEST` | SSTables vivas por nivel y el log más viejo que aún se necesita |
| `LOCK` | Lock del sistema operativo mientras la base está abierta |
| `kv/` | La base de un miembro, como la de un nodo solo |
| `raft/<primer índice>.seg` | Segmentos de 64 MiB del log de Raft, con CRC32 por registro |
| `raft/state`, `raft/applied`, `raft/start` | Término y voto, última entrada aplicada, y la última entrada compactada |
| `raft/snapshot` | El último snapshot de la base, con la membresía |
| `raft/BOOTSTRAP` | Los miembros con que arrancó el clúster, base de los cambios del log |

## Decisiones técnicas

| Decisión | Por qué |
|---|---|
| Escribir el motor, Raft y el protocolo desde cero | El objetivo es entender y probar cada capa; sin dependencias que oculten cómo se pierde o se conserva un dato |
| Raft como máquina de estados sin I/O | La misma lógica corre en producción con hilos y TCP y en el simulador con un reloj virtual, y cada falla se reproduce desde su semilla |
| Lecturas con `ReadIndex`, no por el log | Una lectura linealizable cuesta una ronda de heartbeats, no una escritura en disco en tres nodos |
| *Group commit* con un líder de grupo | Un `fsync` cuesta milisegundos; repartirlo entre las escrituras que esperan multiplica el rendimiento sin relajar la durabilidad |
| Membresía de un nodo a la vez, no *joint consensus* | Cualquier mayoría de la configuración vieja y la nueva se traslapan, así que basta un solo paso; es más simple de probar |
| La membresía inicial en `raft/BOOTSTRAP` | El log guarda cambios; reiniciar con otro `--cluster` reescribiría su historia, así que esa lista se lee una sola vez |
| Un solo puerto para clientes y nodos | Un firewall y un certificado menos; el *handshake* (`STRA` o `STRR`) distingue a unos de otros |
| HMAC con nonces entre nodos en vez de comparar el secreto | El secreto nunca viaja y una conversación grabada no se puede repetir |
| rustls con `ring` y `lz4_flex` en modo seguro | Sin OpenSSL ni CMake al compilar, y sin código `unsafe` propio |
| Métricas servidas a mano | Un endpoint de texto no justifica un framework web; la respuesta se arma en un `String` |
| Simulación determinista además de pruebas con TCP | Las particiones y caídas que dan problemas son raras en una red real; el simulador las produce a miles por segundo |
| Todo `fsync` pasa por `strata-fs` | La simulación sabe exactamente qué quedó en disco y puede simular un corte de luz; clippy prohíbe llamar a `sync_all` o `sync_data` por fuera |
| La posición aplicada dentro de la base, no solo en un archivo aparte | Se escribe en el mismo lote atómico que los datos, así que la base siempre dice exactamente qué entradas tiene, y un `cas` nunca se reaplica |
| Caos con procesos reales además de la simulación | La simulación cubre el código, no los hilos, sockets, temporizadores ni el `fsync` del sistema operativo; el caos sí |

## Pruebas

240 pruebas en `cargo test --workspace`, varias de ellas con proptest (cientos de casos cada una), más la simulación y
el caos largos en CI:

| Prueba | Qué comprueba |
|---|---|
| `strata-storage/tests/db.rs` | Recuperación de *torn writes* y de colas de ceros, corrupción reportada sin reparar, flush y compactación concurrentes con lecturas, scans y snapshots contra un modelo en memoria (proptest), *group commit* que sobrevive a reabrir, un grupo fallido que avisa a cada escritor, checkpoints consistentes y compresión con caché |
| `strata-raft/tests/protocol.rs` | Elecciones, replicación, snapshots y membresía: un nodo agregado se pone al día, un líder que se quita a sí mismo deja el mando, cambios de uno en uno, y una prueba con propiedades de cambios de membresía bajo fallas que comprueba que dos nodos nunca aplican entradas distintas |
| `strata-protocol/tests` | Ida y vuelta de cada petición y respuesta (proptest) y el cliente contra un servidor de prueba |
| `strata-server/tests/server.rs` | El servidor sobre TCP: errores de protocolo, límites, cierre ordenado, scans paginados, status, token, checkpoints, clientes v2, TLS y métricas |
| `strata-server/tests/cluster.rs` | Clústeres reales: replicación, redirecciones, fallas del líder, reinicios, snapshots, un nodo que se une y otro que sale, secretos distintos rechazados y TLS entre nodos |
| `strata-server/tests/binary.rs`, `strata-cli/tests/cli.rs` | Los binarios de punta a punta: el nodo como proceso, y cada comando del cliente (`scan`, `status`, `member`, `checkpoint`, `--token`) contra un nodo y un clúster |
| `strata-server/tests/chaos.rs` | Tres procesos `strata` reales bajo `kill -9`, caídas de la mayoría o de todos y `SIGSTOP`, con lecturas, escrituras, borrados y `cas`: la historia debe ser linealizable y los tres deben terminar con los mismos datos |
| `strata-sim/tests/sim.rs` | Semillas bajo todas las fallas, cinco miembros, snapshots frecuentes, membresía cambiante, cortes de luz, reproducción exacta y dos errores a propósito que la simulación atrapa: lecturas sin `ReadIndex` y nodos sin `fsync` |

### Simulación determinista

```bash
cargo run --release -p strata-sim -- --seeds 1000                 # semillas 0 a 999
cargo run --release -p strata-sim -- --seed 1234 --trace          # reproduce una, evento por evento
cargo run --release -p strata-sim -- --seeds 200 --unsafe-local-reads   # un error a propósito, atrapado
cargo run --release -p strata-sim -- --seeds 40 --unsafe-no-sync        # sin fsync: un corte de luz pierde escrituras
```

[`strata-sim`](crates/strata-sim) corre un clúster entero en un hilo. Cada nodo es la `Replica` real, sobre archivos reales
en `/dev/shm`; lo que la rodea se simula:

- **Reloj**: tiempo virtual que salta de evento en evento; el reloj de cada nodo corre hasta 30 % rápido o lento.
- **Red**: cada mensaje lleva un retraso al azar, así que se adelantan unos a otros; algunos se pierden o se duplican.
- **Fallas**: caídas y reinicios desde el disco, particiones (un nodo aislado, el líder aislado, mayoría y minoría, dos
  mitades unidas por un nodo, un enlace cortado en un sentido), pausas, tormentas de red y **cambios de membresía**: el
  líder agrega nodos nuevos que arrancan con `--join` y quita miembros, que se apagan cuando la baja se confirma.
- **Discos**: cada caída es un corte de luz. Cada `fsync` pasa por [`strata-fs`](crates/strata-fs), que le avisa a la
  simulación; ella guarda lo que cada uno dejó durable. Al caerse un nodo, sus archivos vuelven a ese estado: el
  contenido de cada archivo según su último `fsync` (más, si solo creció, un pedazo al azar de lo que se agregó
  después, desde nada hasta todo), y las entradas de cada directorio según su último `fsync`, así que un archivo creado
  sin sincronizar el directorio desaparece y uno borrado sin sincronizarlo reaparece. `--keep-unsynced` vuelve a la
  caída de solo el proceso, que conserva todo. Para que cada semilla siga siendo reproducible, la caída espera a que el
  hilo de flush y compactación de la base esté libre, así que la simulación no corta un flush a la mitad.
- **Clientes** que escriben valores únicos, borran, leen y hacen `cas` sobre pocas claves, siguen redirecciones y
  registran cada operación. Un `cas` que no escribe cuenta como una lectura del valor que devolvió.

Una ejecución falla si dos nodos son líderes en el mismo término, si el código de un nodo entra en pánico o devuelve un
error, si ninguna escritura funciona 5 s después de las fallas, si los miembros no terminan con los mismos datos o si la
historia **no es linealizable** (búsqueda de Wing y Gong con la memoización de Lowe, por clave). En 2 000 semillas con
configuración aleatoria (3,6 millones de operaciones, 6 720 caídas, 1 513 altas y 1 040 bajas de miembros) no hubo una
sola falla. Con fsync activo, las caídas solo deshacen cambios de directorio aún no sincronizados (107 archivos creados o
borrados, en 93 semillas) y no pierden ningún byte escrito: cada escritura se sincroniza antes de responder. Con
`--unsafe-no-sync`, las caídas pierden miles de bytes y fallan 6 de las primeras 30 semillas (historias no linealizables
o un nodo que no puede volver). Un error metido a propósito, como servir lecturas sin
`ReadIndex`, falla en una de cada veinte.

### Caos con procesos reales

```bash
cargo test --release -p strata-server --test chaos -- --nocapture                         # 10 s de fallas
STRATA_CHAOS_SECS=120 cargo test --release -p strata-server --test chaos -- --nocapture   # dos minutos
STRATA_CHAOS_SEED=1234 cargo test --release -p strata-server --test chaos -- --nocapture  # repite las decisiones de una semilla
```

[`tests/chaos.rs`](crates/strata-server/tests/chaos.rs) levanta tres procesos `strata` con durabilidad completa y cuatro
clientes que leen, escriben, borran y hacen `cas` sobre tres claves. Mientras tanto, un *nemesis*:

- mata un nodo con `kill -9` (el líder o no) y lo vuelve a levantar sobre sus archivos;
- mata a la mayoría o a todos a la vez, así que nada se confirma hasta que vuelven y lo confirmado tiene que salir de sus
  discos;
- congela un nodo con `SIGSTOP` y lo despierta con `SIGCONT`, como una máquina sobrecargada.

Al terminar, las escrituras tienen que volver a funcionar, los tres nodos tienen que aplicar el mismo log y tener los
mismos datos (abiertos directamente desde sus directorios), y la historia tiene que ser linealizable según el mismo
verificador de la simulación. En dos corridas de 45 s se respondieron unas 300 000 operaciones con 27 y 32 `kill -9`
(4 y 9 de la mayoría o más) sin una falla.

La prueba está aislada: cada nodo guarda sus archivos en su propio directorio temporal y escucha en un puerto libre de
`127.0.0.1`, y el *nemesis* solo envía señales a los procesos que la prueba lanzó. No necesita root, no toca la
configuración de red ni nada fuera de sus directorios temporales, que se borran al final.

## Desarrollo

```bash
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
scripts/capture_screenshots.sh        # regenera las imágenes de docs/images (necesita openssl y Rich)
```

### Convenciones

- El código, los identificadores y los comentarios van en inglés; la documentación para usuarios, en español.
- `unsafe` está prohibido en todo el workspace y clippy *pedantic* corre con `-D warnings` en CI.
- CI corre formato, clippy y pruebas, 500 semillas de simulación, dos minutos de caos con procesos reales y la
  compilación con la versión mínima de Rust.

## Licencia

A tu elección, [MIT](LICENSE-MIT) o [Apache 2.0](LICENSE-APACHE).

---

<div align="center">
<sub>Hecho por <a href="https://github.com/IrvinSegura">Irvin Segura</a> · <a href="LICENSE-MIT">MIT</a> o <a href="LICENSE-APACHE">Apache-2.0</a></sub>
</div>
