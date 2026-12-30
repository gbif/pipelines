set -e
cd "$(dirname "$0")"
# The stack is for Lombok, which can overflow it on the large generated classes
MAVEN_OPTS="-Xmx4G -Xss8m" mvn -f ../../../pom.xml package -pl gbif/ingestion/spark-connect -am -DskipTests
rclone --progress copy target/spark-connect-4.0.62-SNAPSHOT-shaded.jar prod:/tmp
kubectl --context production -n production delete --ignore-not-found -f manifest-prod.yaml
kubectl --context production -n production apply -f manifest-prod.yaml
