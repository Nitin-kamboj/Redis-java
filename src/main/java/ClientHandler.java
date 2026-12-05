import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;

// used Runner here to handle user properly if one user is disconnected it won't affect other user.
public class ClientHandler implements Runnable {
    private final Socket clientSocket;
    private static ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();

    // different socketClient for every different user.
    public ClientHandler(Socket socket) {
        this.clientSocket = socket;
    }

    // this run function is used to send response to the user.
    @Override
    public void run() {
        try {
            // inputStream is used to read multiple requests from the user.
            InputStream inputStream = clientSocket.getInputStream();
            byte[] buffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = inputStream.read(buffer)) != -1) {
                String rawRequest = new String(buffer, 0, bytesRead, StandardCharsets.UTF_8);
                String[] parts = rawRequest.split("\r\n");
                if (parts.length < 3) continue;

                String command = parts[2];
                if(command.equalsIgnoreCase("PING")) {
                    clientSocket.getOutputStream().write("+PONG\r\n".getBytes());
                }
                else if(command.equalsIgnoreCase("ECHO")){
                    String arg = parts[4];
                    byte[] argBytes = arg.getBytes(StandardCharsets.UTF_8);
                    String response = "$" + argBytes.length + "\r\n" + arg + "\r\n";
                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                }
                else if(command.equalsIgnoreCase("SET")){
                    map.put(parts[4], parts[6]);
                    clientSocket.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                } else if (command.equalsIgnoreCase("GET")) {
                    String arg = parts[4];
                    String value = map.get(arg);
                    if(value == null){
                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                    }
                    else {
                        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
                        String response = "$" + valueBytes.length + "\r\n" + value + "\r\n";
                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                    }
                }
                clientSocket.getOutputStream().flush();
            }
        } catch (IOException e) {
            System.err.println("Client connection error: " + e.getMessage());
        } finally {
            try {
                clientSocket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }
}
