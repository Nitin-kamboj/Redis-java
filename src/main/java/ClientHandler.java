import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

// used Runner here to handle user properly if one user is disconnected it won't affect other user.
public class ClientHandler implements Runnable {
    private final Socket clientSocket;
    private static final Object listLock = new Object();
    private static ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, Long> secondsMap = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, Long> miliSecondMap = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, ArrayList<String>> listMap = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Deque<BlockedWaiter>> waitersMap = new ConcurrentHashMap<>();
    private boolean setMulti = false;
    Queue<String> transctionQueue = new ArrayDeque<>();
    private String role;
    private final String master_replid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    private int offset = 0;
    private static final byte[] EMPTY_RDB = Base64.getDecoder().decode(
            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
    );
    private static final List<OutputStream> replicas = Collections.synchronizedList(new ArrayList<>());
    private final boolean isFromMaster;

    // different socketClient for every different user.
    public ClientHandler(Socket socket, String role, boolean isFrommaster) {
        this.clientSocket = socket;
        this.role = role;
        this.isFromMaster = isFrommaster;
    }
    public ClientHandler(Socket socket, String role) {
        this(socket, role, false);
    }

    private static class BlockedWaiter {
        String poppedKey;
        String poppedValue;
        boolean fulfilled = false;
    }

    // this run function is used to send response to the user.
    @Override
    public void run() {
        try {
            // inputStream is used to read multiple requests from the user.
            InputStream inputStream = clientSocket.getInputStream();
            String[] parts;
            while ((parts = readCommandAsParts(inputStream)) != null) {
                String rawRequest = String.join("\r\n", parts) + "\r\n";
                if (parts.length < 3) continue;

                String command = parts[2];
                if(command.equalsIgnoreCase("MULTI")){
                    setMulti = true;
                    clientSocket.getOutputStream().write("+OK\r\n".getBytes());
                }
                else if (command.equalsIgnoreCase("EXEC")) {
                    if(setMulti == false){
                        clientSocket.getOutputStream().write("-ERR EXEC without MULTI\r\n".getBytes());
                    }
                    else if(transctionQueue.isEmpty()){
                        setMulti = false;
                        clientSocket.getOutputStream().write("*0\r\n".getBytes());
                    }
                    else {
                        setMulti = false;
                        StringBuilder arrayResponse = new StringBuilder();
                        arrayResponse.append("*").append(transctionQueue.size()).append("\r\n");

                        while (!transctionQueue.isEmpty()) {
                            String queuedRequest = transctionQueue.poll();
                            String[] queuedParts = queuedRequest.split("\r\n");
                            arrayResponse.append(executeCommand(queuedParts));
                        }
                        clientSocket.getOutputStream().write(arrayResponse.toString().getBytes(StandardCharsets.UTF_8));
                    }
                } else if (command.equalsIgnoreCase("DISCARD")) {
                    if (!setMulti) {
                        clientSocket.getOutputStream().write("-ERR DISCARD without MULTI\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    else {
                        setMulti = false;
                        transctionQueue.clear();
                        clientSocket.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                }

                // if setMulti is true, to include all the next function inside the queue until "EXEC" is called
                else if(setMulti){
                    transctionQueue.add(rawRequest);
                    clientSocket.getOutputStream().write("+QUEUED\r\n".getBytes());
                }
                else if (command.equalsIgnoreCase("PSYNC")) {
                    OutputStream out = clientSocket.getOutputStream();
                    // 1. Send FULLRESYNC header
                    String fullResync = "+FULLRESYNC " + master_replid + " " + offset + "\r\n";
                    out.write(fullResync.getBytes(StandardCharsets.UTF_8));

                    // 2. Send RDB length prefix, then raw binary bytes (NO trailing \r\n)
                    String rdbHeader = "$" + EMPTY_RDB.length + "\r\n";
                    out.write(rdbHeader.getBytes(StandardCharsets.UTF_8));
                    out.write(EMPTY_RDB);
                    out.flush();
                    replicas.add(out);
                }
                else {
                    boolean isGetAck = command.equalsIgnoreCase("REPLCONF")
                            && parts.length > 4
                            && parts[4].equalsIgnoreCase("GETACK");

                    String response = executeCommand(parts);
                    if (response != null && (!isFromMaster || isGetAck)) {
                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                    }
                    if (command.equalsIgnoreCase("SET")) {
                        byte[] data = rawRequest.getBytes(StandardCharsets.UTF_8);
//                        for(OutputStream replica: replicas){
//                            try {
//                                replica.write(data);
//                                replica.flush();
//                            }
//                            catch (IOException e) {
//                                    replicas.remove(replica);
//                                }
//                        }
                        synchronized (replicas) {
                            Iterator<OutputStream> it = replicas.iterator();
                            while (it.hasNext()) {
                                OutputStream replica = it.next();
                                try {
                                    replica.write(data);
                                    replica.flush();
                                } catch (IOException e) {
                                    it.remove();
                                }
                            }
                        }
                    }
                }
                clientSocket.getOutputStream().flush();

                if (isFromMaster) {
                    this.offset += rawRequest.getBytes(StandardCharsets.UTF_8).length;
                }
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

    private String executeCommand(String[] parts) {
        String command = parts[2];

        if (command.equalsIgnoreCase("PING")) {
            return "+PONG\r\n";
        } else if (command.equalsIgnoreCase("ECHO")) {
            String arg = parts[4];
            byte[] argBytes = arg.getBytes(StandardCharsets.UTF_8);
            return "$" + argBytes.length + "\r\n" + arg + "\r\n";
        } else if (command.equalsIgnoreCase("SET")) {
            map.put(parts[4], parts[6]);
            secondsMap.remove(parts[4]);
            miliSecondMap.remove(parts[4]);
            if (parts.length > 8) {
                if (parts[8].equalsIgnoreCase("EX")) {
                    secondsMap.put(parts[4], System.currentTimeMillis() + Long.parseLong(parts[10]) * 1000L);
                } else if (parts[8].equalsIgnoreCase("PX")) {
                    miliSecondMap.put(parts[4], System.currentTimeMillis() + Long.parseLong(parts[10]));
                }
            }
            return "+OK\r\n";
        } else if (command.equalsIgnoreCase("GET")) {
            String arg = parts[4];
            String value = map.get(arg);
            if (value == null) {
                return "$-1\r\n";
            } else if (secondsMap.get(arg) != null && secondsMap.get(arg) <= System.currentTimeMillis()) {
                map.remove(arg);
                secondsMap.remove(arg);
                return "$-1\r\n";
            } else if (miliSecondMap.get(arg) != null && miliSecondMap.get(arg) <= System.currentTimeMillis()) {
                map.remove(arg);
                miliSecondMap.remove(arg);
                return "$-1\r\n";
            } else {
                byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
                return "$" + valueBytes.length + "\r\n" + value + "\r\n";
            }
        } else if (command.equalsIgnoreCase("RPUSH")) {
            synchronized (listLock) {
                String arg = parts[4];
                ArrayList<String> list = listMap.get(arg);
                if (list == null) {
                    listMap.put(parts[4], new ArrayList<>());
                }
                int i = 6;
                while (i < parts.length) {
                    list = listMap.get(arg);
                    list.add(parts[i]);
                    i += 2;
                }
                String response = ":" + list.size() + "\r\n";
                notifyWaiters(parts[4], list);
                return response;
            }
        } else if (command.equalsIgnoreCase("LRANGE")) {
            synchronized (listLock) {
                if (!listMap.containsKey(parts[4])) {
                    return "*0\r\n";
                } else {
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
                        return "*0\r\n";
                    } else {
                        if (end_index >= list.size()) {
                            end_index = list.size() - 1;
                        }
                        StringBuilder response = new StringBuilder("*" + (end_index - start_index + 1) + "\r\n");
                        while (start_index <= end_index && start_index < list.size()) {
                            String item = list.get(start_index);
                            byte[] itemBytes = item.getBytes(StandardCharsets.UTF_8);
                            response.append("$").append(itemBytes.length).append("\r\n").append(item).append("\r\n");
                            start_index++;
                        }
                        return response.toString();
                    }
                }
            }
        } else if (command.equalsIgnoreCase("LPUSH")) {
            synchronized (listLock) {
                String arg = parts[4];
                ArrayList<String> list = listMap.get(arg);
                if (list == null) {
                    listMap.put(parts[4], new ArrayList<>());
                }
                int i = 6;
                while (i < parts.length) {
                    list = listMap.get(arg);
                    list.addFirst(parts[i]);
                    i += 2;
                }
                String response = ":" + list.size() + "\r\n";
                notifyWaiters(arg, list);
                return response;
            }
        } else if (command.equalsIgnoreCase("LLEN")) {
            String key = parts[4];
            List<String> list = listMap.get(key);
            int size = (list == null) ? 0 : list.size();
            return ":" + size + "\r\n";
        } else if (command.equalsIgnoreCase("LPOP")) {
            String key = parts[4];
            List<String> list = listMap.get(key);

            if (parts.length > 6) {
                int count = Integer.parseInt(parts[6]);
                if (list == null || count <= 0) {
                    return "*0\r\n";
                } else {
                    synchronized (list) {
                        if (list.isEmpty()) {
                            return "*0\r\n";
                        } else {
                            int popCount = Math.min(count, list.size());
                            StringBuilder sb = new StringBuilder();
                            sb.append("*").append(popCount).append("\r\n");

                            for (int i = 0; i < popCount; i++) {
                                String removed = list.removeFirst();
                                byte[] itemBytes = removed.getBytes(StandardCharsets.UTF_8);
                                sb.append("$").append(itemBytes.length).append("\r\n")
                                        .append(removed).append("\r\n");
                            }
                            if (list.isEmpty()) {
                                listMap.remove(key);
                            }
                            return sb.toString();
                        }
                    }
                }
            } else {
                if (list == null) {
                    return "$-1\r\n";
                } else {
                    synchronized (list) {
                        if (list.isEmpty()) {
                            return "$-1\r\n";
                        } else {
                            String removedItem = list.removeFirst();
                            if (list.isEmpty()) {
                                listMap.remove(key);
                            }
                            byte[] itemBytes = removedItem.getBytes(StandardCharsets.UTF_8);
                            return "$" + itemBytes.length + "\r\n" + removedItem + "\r\n";
                        }
                    }
                }
            }
        } else if (command.equalsIgnoreCase("BLPOP")) {
            double timeoutSeconds = Double.parseDouble(parts[parts.length - 1]);
            long timeoutMillis = (long) (timeoutSeconds * 1000L);
            ArrayList<String> keys = new ArrayList<>();
            for (int i = 4; i < parts.length - 2; i += 2) {
                keys.add(parts[i]);
            }

            String poppedKey = null;
            String poppedValue = null;

            synchronized (listLock) {
                // 1. Check if any key already has an item
                for (String key : keys) {
                    ArrayList<String> list = listMap.get(key);
                    if (list != null && !list.isEmpty()) {
                        poppedKey = key;
                        poppedValue = list.removeFirst();
                        if (list.isEmpty()) listMap.remove(key);
                        break;
                    }
                }

                // 2. Only block if ALL lists were empty
                if (poppedValue == null) {
                    BlockedWaiter waiter = new BlockedWaiter();
                    for (String key : keys) {
                        waitersMap.computeIfAbsent(key, k -> new ArrayDeque<>()).addLast(waiter);
                    }

                    long deadline = (timeoutMillis > 0) ? System.currentTimeMillis() + timeoutMillis : 0L;
                    while (!waiter.fulfilled) {
                        try {
                            if (timeoutSeconds == 0) {
                                listLock.wait();
                            } else {
                                long remaining = deadline - System.currentTimeMillis();
                                if (remaining <= 0) break;
                                listLock.wait(remaining);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }

                    // 3. Clean up waiter safely
                    for (String key : keys) {
                        Deque<BlockedWaiter> waiterQue = waitersMap.get(key);
                        if (waiterQue != null) {
                            waiterQue.remove(waiter);
                            if (waiterQue.isEmpty()) waitersMap.remove(key);
                        }
                    }

                    if (waiter.fulfilled) {
                        poppedKey = waiter.poppedKey;
                        poppedValue = waiter.poppedValue;
                    }
                }
            }

            // 4. Return RESP response (*2 array if popped, *-1 if timed out)
            if (poppedValue == null) {
                return "*-1\r\n";
            } else {
                byte[] keyBytes = poppedKey.getBytes(StandardCharsets.UTF_8);
                byte[] valBytes = poppedValue.getBytes(StandardCharsets.UTF_8);
                return "*2\r\n"
                        + "$" + keyBytes.length + "\r\n" + poppedKey + "\r\n"
                        + "$" + valBytes.length + "\r\n" + poppedValue + "\r\n";
            }
        } else if (command.equalsIgnoreCase("INCR")) {
            String key = parts[4];
            if (!map.containsKey(key)) {
                map.put(key, "1");
                return ":1\r\n";
            } else {
                try {
                    long value = Long.parseLong(map.get(key)) + 1;
                    map.put(key, String.valueOf(value));
                    return ":" + value + "\r\n";
                } catch (NumberFormatException e) {
                    return "-ERR value is not an integer or out of range\r\n";
                }
            }
        } else if (command.equalsIgnoreCase(("WATCH"))) {
            return "+OK\r\n";

        }
        else if (command.equalsIgnoreCase("INFO")) {
            String info = "role:" + this.role
                    + "\r\nmaster_replid:" + master_replid
                    + "\r\nmaster_repl_offset:" + offset;
            byte[] infoBytes = info.getBytes(StandardCharsets.UTF_8);
            return "$" + infoBytes.length + "\r\n" + info + "\r\n";
        }
        else if(command.equalsIgnoreCase("REPLCONF")){
                if (parts.length > 4 && parts[4].equalsIgnoreCase("GETACK")) {
                    String offsetStr = String.valueOf(this.offset);
                    return "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$"
                            + offsetStr.length() + "\r\n" + offsetStr + "\r\n";
                }
                return "+OK\r\n";
        }
        else if(command.equalsIgnoreCase("WAIT")){
                String numOfReplica = parts[4];
                String time = parts[6];


            return ":" + replicas.size() + "\r\n";
        }
        return "-ERR unknown command '" + command + "'\r\n";
    }

    // notify waiter if any element is added for BLPOP function
    private static void notifyWaiters(String key, ArrayList<String> list) {
        Deque<BlockedWaiter> queue = waitersMap.get(key);
        if (queue == null || queue.isEmpty()) return;

        boolean wokeAny = false;
        while (!queue.isEmpty() && !list.isEmpty()) {
            BlockedWaiter waiter = queue.pollFirst();
            if (waiter != null && !waiter.fulfilled) {
                waiter.poppedKey = key;
                waiter.poppedValue = list.removeFirst();
                waiter.fulfilled = true;
                wokeAny = true;
            }
        }

        if (list.isEmpty()) listMap.remove(key);
        if (queue.isEmpty()) waitersMap.remove(key);
        if (wokeAny) listLock.notifyAll();
    }

    public static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        int prev = -1, curr;
        while ((curr = in.read()) != -1) {
            if (prev == '\r' && curr == '\n') {
                byte[] bytes = baos.toByteArray();
                return new String(bytes, 0, bytes.length - 1, StandardCharsets.UTF_8);
            }
            baos.write(curr);
            prev = curr;
        }
        return null;
    }

    private static String[] readCommandAsParts(InputStream in) throws IOException {
        String header = readLine(in); // e.g. "*3"
        if (header == null || !header.startsWith("*")) return null;

        int count = Integer.parseInt(header.substring(1));
        // Match your existing parts[] layout: ["*N", "$len", "CMD", "$len", "arg1", ...]
        List<String> partsList = new ArrayList<>(1 + count * 2);
        partsList.add(header);
        for (int i = 0; i < count; i++) {
            String lenLine = readLine(in); // e.g. "$3"
            if (lenLine == null || !lenLine.startsWith("$")) return null;
            int len = Integer.parseInt(lenLine.substring(1));
            byte[] data = in.readNBytes(len);
            readLine(in); // consume trailing \r\n
            partsList.add(lenLine);
            partsList.add(new String(data, StandardCharsets.UTF_8));
        }
        return partsList.toArray(new String[0]);
    }
}
