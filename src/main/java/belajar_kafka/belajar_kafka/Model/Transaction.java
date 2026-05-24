package belajar_kafka.belajar_kafka.Model;

public class Transaction {
    public String recid;
    public String no_rek;
    public int amount;

    public Transaction(String recid, String no_rek, int amount){
        this.recid=recid;
        this.no_rek=no_rek;
        this.amount=amount;
    }
}
