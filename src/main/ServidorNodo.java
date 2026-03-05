package main;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.*;
import java.util.concurrent.locks.*;

public class ServidorNodo {

    private String nombreNodo;
    private int puertoClientes;
    private int puertoServidores;

    // Pools
    private ExecutorService poolClientes = Executors.newFixedThreadPool(20);
    private ExecutorService poolReplica = Executors.newFixedThreadPool(10);
    private ExecutorService poolNotificaciones = Executors.newFixedThreadPool(10);

    // Estructuras concurrentes
    private BlockingQueue<String> colaPublicaciones = new LinkedBlockingQueue<>();
    private ConcurrentHashMap<String, PrintWriter> clientesConectados = new ConcurrentHashMap<>();
    private List<InetSocketAddress> otrosServidores = new CopyOnWriteArrayList<>();

    // Sincronización
    private ReentrantLock lockPublicaciones = new ReentrantLock();
    private AtomicLong generadorID = new AtomicLong(0);

    public ServidorNodo(String nombreNodo, int puertoClientes, int puertoServidores) {
        this.nombreNodo = nombreNodo;
        this.puertoClientes = puertoClientes;
        this.puertoServidores = puertoServidores;
    }

    public void agregarServidor(String host, int puerto) {
        otrosServidores.add(new InetSocketAddress(host, puerto));
    }

    public void iniciar() {

        new Thread(this::escucharClientes).start();
        new Thread(this::escucharServidores).start();

        // Consumidor de publicaciones
        new Thread(() -> {
            while (true) {
                try {
                    String mensaje = colaPublicaciones.take();
                    procesarPublicacion(mensaje);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }).start();
    }

    private void escucharClientes() {
        try (ServerSocket serverSocket = new ServerSocket()) {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(puertoClientes));

            while (true) {
                Socket socket = serverSocket.accept();
                poolClientes.execute(() -> manejarCliente(socket));
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void escucharServidores() {
        try (ServerSocket serverSocket = new ServerSocket()) {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(puertoServidores));

            while (true) {
                Socket socket = serverSocket.accept();
                poolReplica.execute(() -> manejarReplica(socket));
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void manejarCliente(Socket socket) {
        try (
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true)
        ) {

            String usuario = "User-" + socket.getPort();
            clientesConectados.put(usuario, out);

            String mensaje;
            while ((mensaje = in.readLine()) != null) {
                if (mensaje.startsWith("POST")) {
                    colaPublicaciones.put("LOCAL|" + mensaje);
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void manejarReplica(Socket socket) {
        try (
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))
        ) {
            String mensaje;
            while ((mensaje = in.readLine()) != null) {
                colaPublicaciones.put("REPLICA|" + mensaje);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void procesarPublicacion(String mensaje) {

        lockPublicaciones.lock();
        try {

            long id = generadorID.incrementAndGet();
            System.out.println("[" + nombreNodo + "] Procesando ID: " + id + " -> " + mensaje);

            // Notificar clientes (pool independiente)
            poolNotificaciones.execute(() -> notificarClientes("Nueva publicación: " + mensaje));

            // Replicar solo si es LOCAL
            if (mensaje.startsWith("LOCAL")) {
                replicar(mensaje);
            }

        } finally {
            lockPublicaciones.unlock();
        }
    }

    private void notificarClientes(String mensaje) {
        for (PrintWriter out : clientesConectados.values()) {
            out.println(mensaje);
        }
    }

    private void replicar(String mensaje) {
        for (InetSocketAddress servidor : otrosServidores) {
            poolReplica.execute(() -> {
                try (
                    Socket socket = new Socket(servidor.getHostName(), servidor.getPort());
                    PrintWriter out = new PrintWriter(socket.getOutputStream(), true)
                ) {
                    out.println(mensaje);
                } catch (IOException e) {
                    System.out.println("Error replicando a " + servidor);
                }
            });
        }
    }

    public static void main(String[] args) {

        ServidorNodo nodo1 = new ServidorNodo("Nodo1", 5000, 6000);
        ServidorNodo nodo2 = new ServidorNodo("Nodo2", 5001, 6001);
        ServidorNodo nodo3 = new ServidorNodo("Nodo3", 5002, 6002);

        nodo1.agregarServidor("localhost", 6001);
        nodo1.agregarServidor("localhost", 6002);

        nodo2.agregarServidor("localhost", 6000);
        nodo2.agregarServidor("localhost", 6002);

        nodo3.agregarServidor("localhost", 6000);
        nodo3.agregarServidor("localhost", 6001);

        nodo1.iniciar();
        nodo2.iniciar();
        nodo3.iniciar();

        System.out.println("=== SISTEMA DISTRIBUIDO CON 3 SERVIDORES INICIADO ===");
    }
}