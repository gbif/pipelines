set -e
cd "$(dirname "$0")"
# The stack is for Lombok, which can overflow it on the large generated classes
MAVEN_OPTS="-Xmx4G -Xss8m" mvn -f ../../../pom.xml package -pl gbif/ingestion/spark-connect -am -DskipTests
rclone --progress copy target/spark-connect-4.0.62-SNAPSHOT-shaded.jar test:/tmp
kubectl --context test -n test delete --ignore-not-found -f manifest.yaml
kubectl --context test -n test apply -f manifest.yaml
