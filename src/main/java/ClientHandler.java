import java.io.*;
import java.net.Socket;

// used Runner here to handle user properly if one user is disconnected it won't affect other user.
public class ClientHandler implements Runnable {
    private final Socket clientSocket;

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
                clientSocket.getOutputStream().write("+PONG\r\n".getBytes());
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
