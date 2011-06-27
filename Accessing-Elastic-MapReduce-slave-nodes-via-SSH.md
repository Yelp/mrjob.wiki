Start by getting the DNS name of your master node:

    you@localhost: emr --describe j-JOBFLOWID | grep MasterPublicDnsName | cut -d'"' -f4
    your-master.amazonaws.com

Copy your private SSH key to it:

    you@localhost: $EMR_PRIVATE_KEY = /your/emr/private/key.pem
    you@localhost: scp -i $EMR_PRIVATE_KEY $EMR_PRIVATE_KEY hadoop@your-master.amazonaws.com:key.pem

SSH to the master node:

    you@localhost: ssh -i $EMR_PRIVATE_KEY hadoop@ec2-0-0-0-0.us-west-1.compute.amazonaws.com

Get the IPs of the slave nodes:

    hadoop@ip-of-master: hadoop dfsadmin -report | grep ^Name | cut -f2 -d: | cut -f2 -d' '
    10.168.0.0
    10.168.0.1

Fix the permissions on the key:

    hadoop@ip-of-master: chmod 600 key.pem

For each slave node, SSH in as you did to the master, using the key you copied:

    hadoop@ip-of-master: ssh -i key.pem hadoop@10.168.0.0

You can now view the log files in `/mnt/var/log/hadoop`:

    hadoop@ip-of-slave-1: ls /mnt/var/log/hadoop
    hadoop-hadoop-datanode-ip-10-168-79-191.us-west-1.compute.internal.log
    hadoop-hadoop-datanode-ip-10-168-79-191.us-west-1.compute.internal.out
    hadoop-hadoop-tasktracker-ip-10-168-79-191.us-west-1.compute.internal.log
    hadoop-hadoop-tasktracker-ip-10-168-79-191.us-west-1.compute.internal.out