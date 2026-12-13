package dslab.broker;

import java.io.PrintWriter;

public interface ElectionManager {
    void handleElect(int id, PrintWriter out);
    void handleDeclare(int id, PrintWriter out);
    void handlePing(PrintWriter out);
    void handleVote(int senderId, int candidateId, PrintWriter out);

    void initiateElection();
    int getLeaderId();
    void start();
    void stop();
}
