import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.io.BufferedReader;
import java.io.InputStreamReader;

public class Main {
  public static void main(String[] args){
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    System.out.println("Logs from your program will appear here!");

    //  Uncomment the code below to pass the first stage
        ServerSocket serverSocket = null;
        Socket clientSocket = null;
        int port = 6379;
        boolean isReplica = false;
        String masterHost = null;
        int masterPort = -1;
      for (int i = 0; i < args.length - 1; i++) {
          if (args[i].equals("--port")) {
              port = Integer.parseInt(args[i + 1]);
          }
          else if(args[i].equals("--replicaof")){
              isReplica = true;
              String[] masterInfo = args[++i].split(" ");
              masterHost = masterInfo[0];
              masterPort = Integer.parseInt(masterInfo[1]);
          }
      }
      String role = isReplica ? "slave" : "master";

        ExecutorService pool = Executors.newCachedThreadPool();
        try {
            if (isReplica && masterHost != null && masterPort != -1) {
                try {
                    Socket masterSocket = new Socket(masterHost, masterPort);
                    OutputStream masterOut = masterSocket.getOutputStream();
                    InputStream masterIn = masterSocket.getInputStream();
                    byte[] buffer = new byte[1024];
                    // 1. Send PING
                    masterOut.write("*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8));
                    masterOut.flush();
                    masterIn.read(buffer); // reads +PONG\r\n

                    // 2a. Send REPLCONF listening-port <PORT>
                    String portStr = String.valueOf(port);
                    String replconf1 = "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$"
                            + portStr.length() + "\r\n" + portStr + "\r\n";
                    masterOut.write(replconf1.getBytes(StandardCharsets.UTF_8));
                    masterOut.flush();
                    masterIn.read(buffer); // reads +OK\r\n

                    // 2b. Send REPLCONF capa psync2
                    String replconf2 = "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";
                    masterOut.write(replconf2.getBytes(StandardCharsets.UTF_8));
                    masterOut.flush();
                    masterIn.read(buffer); // reads +OK\r\n

                    //3 PSYNC
                    String psync = "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
                    masterOut.write(psync.getBytes(StandardCharsets.UTF_8));
                    masterOut.flush();
                    ClientHandler.readLine(masterIn);

                    String rdbHeader = ClientHandler.readLine(masterIn);
                    if (rdbHeader != null && rdbHeader.startsWith("$")) {
                        int rdbLen = Integer.parseInt(rdbHeader.substring(1));
                        masterIn.readNBytes(rdbLen);
                    }

// Handle propagated commands from the master in the background (isFromMaster = true)
                    pool.execute(new ClientHandler(masterSocket, role, true));

                } catch (IOException e) {
                    System.out.println("Failed to connect to master: " + e.getMessage());
                }
            }
          serverSocket = new ServerSocket(port);
          // Since the tester restarts your program quite often, setting SO_REUSEADDR
          // ensures that we don't run into 'Address already in use' errors
          serverSocket.setReuseAddress(true);
          // Wait for connection from client.
          // The below loop is to handle multiple client, even though if there is only 1 client this loop will run one time
          while (true) {
            clientSocket = serverSocket.accept();
            pool.execute(new ClientHandler(clientSocket, role ));
          }
        } catch (IOException e) {
          System.out.println("IOException: " + e.getMessage());
        } finally {
          try {
            if (clientSocket != null) {
              clientSocket.close();
            }
          } catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
          }
        }
  }
}
