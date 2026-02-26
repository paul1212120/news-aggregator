JAVAC = javac
JAVA = java
CP = .:lib/*
MAIN = Tema1

build:
	$(JAVAC) -cp "$(CP)" *.java

run:
	$(JAVA) -cp "$(CP)" $(MAIN) $(ARGS)

clean:
	rm -f *.class
	rm -f *.txt