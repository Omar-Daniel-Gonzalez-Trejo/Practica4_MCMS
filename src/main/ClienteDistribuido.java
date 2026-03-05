package main;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;

public class ClienteDistribuido {

    private static final List<Integer> PUERTOS =
            Arrays.asList(5000, 5001, 5002);

    private static int indiceServidor = 0;

    // Productor–Consumidor
    private static BlockingQueue<String> colaEnvio =
            new LinkedBlockingQueue<>();

    // Exclusión mutua para escritura
    private static ReentrantLock lockEnvio = new ReentrantLock();

    public static void main(String[] args) {

        conectarAServidor();
    }

    private static void conectarAServidor() {

        while (true) {

            int puerto = PUERTOS.get(indiceServidor);
            indiceServidor = (indiceServidor + 1) % PUERTOS.size();

            try (
                Socket socket = new Socket("localhost", puerto);
                BufferedReader entrada = new BufferedReader(
                        new InputStreamReader(socket.getInputStream()));
                PrintWriter salida = new PrintWriter(
                        socket.getOutputStream(), true);
                Scanner scanner = new Scanner(System.in)
            ) {

                System.out.println("Conectado al servidor en puerto " + puerto);

                // 🔹 Hilo consumidor (envía mensajes)
                Thread hiloEnvio = new Thread(() -> {
                    while (true) {
                        try {
                            String mensaje = colaEnvio.take();

                            lockEnvio.lock();
                            try {
                                salida.println("POST|Usuario|" + mensaje);
                            } finally {
                                lockEnvio.unlock();
                            }

                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });

                // 🔹 Hilo receptor
                Thread hiloRecepcion = new Thread(() -> {
                    try {
                        String respuesta;
                        while ((respuesta = entrada.readLine()) != null) {
                            System.out.println("Servidor: " + respuesta);
                        }
                    } catch (IOException e) {
                        System.out.println("Conexión perdida.");
                    }
                });

                hiloEnvio.start();
                hiloRecepcion.start();

                // 🔹 Productor (entrada del usuario)
                while (true) {
                    System.out.print("Escribe una publicación: ");
                    String mensaje = scanner.nextLine();
                    colaEnvio.put(mensaje);
                }

            } catch (Exception e) {
                System.out.println("Servidor en puerto " + puerto + " no disponible.");
                System.out.println("Intentando siguiente servidor...\n");
            }
        }
    }
}
