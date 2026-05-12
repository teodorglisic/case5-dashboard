package test.demo.case5kafkadashboard;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;

@Controller
public class Case5Controller {

    List<KafkaMessage> delayedResults = new ArrayList<>();

    @Autowired
    private WebService webService;


    @GetMapping(path = "/status")
    public String getDashboard(Model model) {


        for(Object item: webService.getFromDelaysTopic()) {
            KafkaMessage message = KafkaMessage.parseMessage((String) item);
            if (message != null) {
                delayedResults.add(message);
            }
        }

        model.addAttribute("delayMessages", delayedResults);
        return "dashboard";
    }

}
