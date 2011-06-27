Start by adding your EMR identity to your SSH agent:

    you@localhost: ssh-add /your/emr/private/key.pem

Start by getting the DNS name of your master node:

    you@localhost: emr --describe j-JOBFLOWID | grep MasterPublicDnsName | cut -d'"' -f4
    your-master.amazonaws.com

SSH to the master node with agent forwarding enabled:

    you@localhost: ssh -A $EMR_PRIVATE_KEY hadoop@ec2-0-0-0-0.us-west-1.compute.amazonaws.com

Get the IPs of the slave nodes:

    hadoop@ip-of-master: hadoop dfsadmin -report | grep ^Name | cut -f2 -d: | cut -f2 -d' '
    10.168.0.0
    10.168.0.1

You can now SSH to slave nodes from the master:

    hadoop@ip-of-master: ssh hadoop@10.168.0.0

You can now view the log files in `/mnt/var/log/hadoop`:

    hadoop@ip-of-slave-1: ls /mnt/var/log/hadoop
    hadoop-hadoop-datanode-ip-10-168-79-191.us-west-1.compute.internal.log
    hadoop-hadoop-datanode-ip-10-168-79-191.us-west-1.compute.internal.out
    hadoop-hadoop-tasktracker-ip-10-168-79-191.us-west-1.compute.internal.log
    hadoop-hadoop-tasktracker-ip-10-168-79-191.us-west-1.compute.internal.out