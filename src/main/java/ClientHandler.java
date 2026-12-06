import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

// used Runner here to handle user properly if one user is disconnected it won't affect other user.
public class ClientHandler implements Runnable {
    private final Socket clientSocket;
    private static ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, Long> secondsMap = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, Long> miliSecondMap = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, ArrayList<String>> listMap = new ConcurrentHashMap<>();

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
                    secondsMap.remove(parts[4]);
                    miliSecondMap.remove(parts[4]);
                    if (parts.length > 8) {
                        if (parts[8].equalsIgnoreCase("EX")) {
                            secondsMap.put(parts[4], System.currentTimeMillis() + Long.parseLong(parts[10]) * 1000L);
                        } else if (parts[8].equalsIgnoreCase("PX")) {
                            miliSecondMap.put(parts[4],System.currentTimeMillis() + Long.parseLong(parts[10]));
                        }
                    }
                    clientSocket.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                } else if (command.equalsIgnoreCase("GET")) {
                    String arg = parts[4];
                    String value = map.get(arg);
                    if(value == null){
                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                    }
                    else if(secondsMap.get(arg) != null && secondsMap.get(arg) <= System.currentTimeMillis()){
                        map.remove(arg);
                        secondsMap.remove(arg);
                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                    }
                    else if(miliSecondMap.get(arg) != null && miliSecondMap.get(arg) <= System.currentTimeMillis()){
                        map.remove(arg);
                        miliSecondMap.remove(arg);
                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                    }
                    else {
                        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
                        String response = "$" + valueBytes.length + "\r\n" + value + "\r\n";
                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                    }
                }
                else if(command.equalsIgnoreCase("RPUSH")){
                    String arg = parts[4];
                    List<String> list = listMap.get(arg);
                    if(list == null){
                        listMap.put(parts[4], new ArrayList<>());
                    }
                    int i = 6;
                    while(i < parts.length){
                        list = listMap.get(arg);
                        list.add(parts[i]);
                        i+=2;
                    }
                    String response = ":" + list.size() + "\r\n";
                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                } else if (command.equalsIgnoreCase("LRANGE")) {
                        if(!listMap.containsKey(parts[4])){
                            clientSocket.getOutputStream().write("*0\r\n".getBytes());
                        }
                        else {
                            ArrayList<String> list = listMap.get(parts[4]);
                            int start_index = Integer.parseInt(parts[6]);
                            int end_index = Integer.parseInt(parts[8]);
                            if (start_index < 0) {
                                start_index = Math.max(0, list.size() + start_index);
                            }
                            if (end_index < 0) {
                                end_index = list.size() + end_index;
                            }
                            if (start_index > end_index || list.size() <= start_index || end_index < 0) {
                                clientSocket.getOutputStream().write("*0\r\n".getBytes());
                            }
                            else {
                                    if (end_index >= list.size()) {
                                        end_index = list.size() - 1;
                                    }
                                    String response = "*" + (end_index - start_index + 1) + "\r\n";
                                    while (start_index <= end_index && start_index < list.size()) {
                                        String item = list.get(start_index);
                                        byte[] itemBytes = item.getBytes(StandardCharsets.UTF_8);
                                        response += "$" + itemBytes.length + "\r\n" + item + "\r\n";
                                        start_index++;
                                    }
                                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));

                            }
                        }
                }
                else if(command.equalsIgnoreCase("LPUSH")){
                    String arg = parts[4];
                    List<String> list = listMap.get(arg);
                    if(list == null){
                        listMap.put(parts[4], new ArrayList<>());
                    }
                    int i = 6;
                    while(i < parts.length){
                        list = listMap.get(arg);
                        list.addFirst(parts[i]);
                        i+=2;
                    }
                    String response = ":" + list.size() + "\r\n";
                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                }
                import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

// used Runner here to handle user properly if one user is disconnected it won't affect other user.
                public class ClientHandler implements Runnable {
                    private final Socket clientSocket;
                    private static ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();
                    private static ConcurrentHashMap<String, Long> secondsMap = new ConcurrentHashMap<>();
                    private static ConcurrentHashMap<String, Long> miliSecondMap = new ConcurrentHashMap<>();
                    private static ConcurrentHashMap<String, ArrayList<String>> listMap = new ConcurrentHashMap<>();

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
                                    secondsMap.remove(parts[4]);
                                    miliSecondMap.remove(parts[4]);
                                    if (parts.length > 8) {
                                        if (parts[8].equalsIgnoreCase("EX")) {
                                            secondsMap.put(parts[4], System.currentTimeMillis() + Long.parseLong(parts[10]) * 1000L);
                                        } else if (parts[8].equalsIgnoreCase("PX")) {
                                            miliSecondMap.put(parts[4],System.currentTimeMillis() + Long.parseLong(parts[10]));
                                        }
                                    }
                                    clientSocket.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                                } else if (command.equalsIgnoreCase("GET")) {
                                    String arg = parts[4];
                                    String value = map.get(arg);
                                    if(value == null){
                                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                                    }
                                    else if(secondsMap.get(arg) != null && secondsMap.get(arg) <= System.currentTimeMillis()){
                                        map.remove(arg);
                                        secondsMap.remove(arg);
                                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                                    }
                                    else if(miliSecondMap.get(arg) != null && miliSecondMap.get(arg) <= System.currentTimeMillis()){
                                        map.remove(arg);
                                        miliSecondMap.remove(arg);
                                        clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                                    }
                                    else {
                                        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
                                        String response = "$" + valueBytes.length + "\r\n" + value + "\r\n";
                                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                                    }
                                }
                                else if(command.equalsIgnoreCase("RPUSH")){
                                    String arg = parts[4];
                                    List<String> list = listMap.get(arg);
                                    if(list == null){
                                        listMap.put(parts[4], new ArrayList<>());
                                    }
                                    int i = 6;
                                    while(i < parts.length){
                                        list = listMap.get(arg);
                                        list.add(parts[i]);
                                        i+=2;
                                    }
                                    String response = ":" + list.size() + "\r\n";
                                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                                } else if (command.equalsIgnoreCase("LRANGE")) {
                                    if(!listMap.containsKey(parts[4])){
                                        clientSocket.getOutputStream().write("*0\r\n".getBytes());
                                    }
                                    else {
                                        ArrayList<String> list = listMap.get(parts[4]);
                                        int start_index = Integer.parseInt(parts[6]);
                                        int end_index = Integer.parseInt(parts[8]);
                                        if (start_index < 0) {
                                            start_index = Math.max(0, list.size() + start_index);
                                        }
                                        if (end_index < 0) {
                                            end_index = list.size() + end_index;
                                        }
                                        if (start_index > end_index || list.size() <= start_index || end_index < 0) {
                                            clientSocket.getOutputStream().write("*0\r\n".getBytes());
                                        }
                                        else {
                                            if (end_index >= list.size()) {
                                                end_index = list.size() - 1;
                                            }
                                            String response = "*" + (end_index - start_index + 1) + "\r\n";
                                            while (start_index <= end_index && start_index < list.size()) {
                                                String item = list.get(start_index);
                                                byte[] itemBytes = item.getBytes(StandardCharsets.UTF_8);
                                                response += "$" + itemBytes.length + "\r\n" + item + "\r\n";
                                                start_index++;
                                            }
                                            clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));

                                        }
                                    }
                                }
                                else if (command.equalsIgnoreCase("LLEN")) {
                                    String key = parts[4];
                                    List<String> list = listMap.get(key);
                                    int size = (list == null) ? 0 : list.size();
                                    String response = ":" + size + "\r\n";
                                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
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
