package net.ayoub.tp3kafkaspringcloudstream.events;

import java.util.Date;

public record PageEvent(String name, String user, Date date, long duration){

}
